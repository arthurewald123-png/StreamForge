"""Radar do Chat: cola o link de uma live, o servidor baixa o chat,
conta as mensagens por minuto, acha os picos e pede para a IA sugerir cortes por rede."""
import collections
import json
import os
import random
import re
import sqlite3
import statistics
import threading
import time
import uuid

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

BASE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("DB_PATH", os.path.join(BASE, "historico.db"))
GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-flash-latest").strip()
CLAUDE_KEY = os.environ.get("ANTHROPIC_API_KEY", "").strip()
CLAUDE_MODEL = os.environ.get("ANTHROPIC_MODEL", "claude-sonnet-5-5").strip()

MANUAL_PADRAO = """TikTok: vertical 9:16, 15 a 45 s. Gancho nos 2 primeiros segundos, humor, linguagem da torcida, texto na tela.
Instagram Reels: vertical 9:16, 15 a 60 s. Parecido com TikTok, edição mais caprichada.
YouTube Shorts: vertical, até 60 s. Título SEMPRE com palavra-chave buscável (time ou jogador) + gancho.
YouTube (vídeo longo): horizontal, 8 a 15 min. Melhores momentos, "o que a torcida mais comentou", resenha.
X: clipe curto + texto rápido, postar em minutos, tom de reação."""

app = FastAPI(title="Radar do Chat")
JOBS: dict[str, dict] = {}


# ---------------- banco (histórico): Supabase se configurado, senão SQLite ----------------
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()
USA_SUPABASE = bool(SUPABASE_URL and SUPABASE_KEY)


def sb(method, params=None, json_body=None, prefer=None):
    h = {"apikey": SUPABASE_KEY, "Content-Type": "application/json"}
    if SUPABASE_KEY.startswith("eyJ"):  # chave antiga (service_role, formato JWT)
        h["Authorization"] = f"Bearer {SUPABASE_KEY}"
    if prefer:
        h["Prefer"] = prefer
    r = requests.request(method, f"{SUPABASE_URL}/rest/v1/analises", params=params, json=json_body, headers=h, timeout=30)
    if r.status_code >= 300:
        raise RuntimeError(f"Supabase respondeu {r.status_code}: {r.text[:200]}")
    return r.json() if r.text else None


def db():
    con = sqlite3.connect(DB_PATH)
    con.execute("""CREATE TABLE IF NOT EXISTS analises(
        id TEXT PRIMARY KEY, criado_em REAL, titulo TEXT, link TEXT, dados TEXT)""")
    return con


def salvar(res: dict):
    if USA_SUPABASE:
        sb("POST", json_body={"id": res["id"], "criado_em": res["criado_em"], "titulo": res["titulo"],
                              "link": res["link"], "dados": res}, prefer="resolution=merge-duplicates")
        return
    with db() as con:
        con.execute("INSERT OR REPLACE INTO analises VALUES (?,?,?,?,?)",
                    (res["id"], res["criado_em"], res["titulo"], res["link"], json.dumps(res, ensure_ascii=False)))


def listar():
    if USA_SUPABASE:
        return [r["dados"] for r in sb("GET", {"select": "dados", "order": "criado_em.desc", "limit": "50"})]
    with db() as con:
        return [json.loads(d) for (d,) in con.execute("SELECT dados FROM analises ORDER BY criado_em DESC LIMIT 50")]


def pegar(aid):
    if USA_SUPABASE:
        rows = sb("GET", {"select": "dados", "id": f"eq.{aid}"})
        return rows[0]["dados"] if rows else None
    with db() as con:
        row = con.execute("SELECT dados FROM analises WHERE id=?", (aid,)).fetchone()
    return json.loads(row[0]) if row else None


def apagar(aid):
    if USA_SUPABASE:
        sb("DELETE", {"id": f"eq.{aid}"})
        return
    with db() as con:
        con.execute("DELETE FROM analises WHERE id=?", (aid,))


# ---------------- 1. baixar o chat ----------------
def ler_live_chat_json(caminho):
    """Lê o arquivo .live_chat.json do yt-dlp (uma ação do replay do chat por linha)."""
    msgs = []
    with open(caminho, encoding="utf-8") as f:
        for linha in f:
            try:
                d = json.loads(linha)
            except Exception:
                continue
            rep = d.get("replayChatItemAction") or {}
            try:
                t = int(rep.get("videoOffsetTimeMsec", d.get("videoOffsetTimeMsec", -1))) / 1000
            except Exception:
                continue
            if t < 0:
                continue
            for a in rep.get("actions", []):
                item = (a.get("addChatItemAction") or {}).get("item") or {}
                r = item.get("liveChatTextMessageRenderer") or item.get("liveChatPaidMessageRenderer")
                if not r:
                    continue
                partes = []
                for run in (r.get("message") or {}).get("runs", []):
                    if "text" in run:
                        partes.append(run["text"])
                    elif "emoji" in run and not run["emoji"].get("isCustomEmoji"):
                        partes.append(run["emoji"].get("emojiId", ""))
                texto = "".join(partes).strip()
                if texto:
                    msgs.append((t, texto))
    return msgs


def baixar_com_ytdlp(link, job):
    import tempfile
    import yt_dlp
    pasta = tempfile.mkdtemp()
    opts = {"skip_download": True, "writesubtitles": True, "subtitleslangs": ["live_chat"],
            "outtmpl": os.path.join(pasta, "chat.%(ext)s"), "quiet": True, "no_warnings": True,
            "geo_bypass": True, "geo_bypass_country": "BR"}
    if os.environ.get("PROXY_BR"):  # proxy no Brasil, para lives bloqueadas fora do país
        opts["proxy"] = os.environ["PROXY_BR"]
    job["etapa"] = "Baixando o chat da live (pode levar alguns minutos em live longa)..."
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(link, download=True)
    arquivos = [os.path.join(pasta, x) for x in os.listdir(pasta) if x.endswith(".json")]
    if not arquivos:
        raise ValueError("O YouTube não entregou o replay do chat desta live. Ela já terminou e tem o chat gravado?")
    return info.get("title") or "Live sem título", ler_live_chat_json(arquivos[0])


def baixar_com_chat_downloader(link, job):
    from chat_downloader import ChatDownloader
    chat = ChatDownloader().get_chat(link, message_types=["text_message"])
    titulo = getattr(chat, "title", "") or "Live sem título"
    msgs = []
    for m in chat:
        t = m.get("time_in_seconds")
        if t is None or t < 0:
            continue
        msgs.append((float(t), m.get("message", "") or ""))
        if len(msgs) % 2000 == 0:
            job["etapa"] = f"Baixando o chat... {len(msgs):,} mensagens".replace(",", ".")
    return titulo, msgs


def baixar_chat(link: str, job: dict):
    if link.strip().lower() == "demo":
        job["etapa"] = "Gerando chat de exemplo (fictício)..."
        return "EXEMPLO FICTÍCIO: Palmeiras x Toluca", chat_demo()
    erros = []
    for nome, func in (("yt-dlp", baixar_com_ytdlp), ("chat-downloader", baixar_com_chat_downloader)):
        try:
            titulo, msgs = func(link.strip(), job)
            if msgs:
                return titulo, msgs
            erros.append(f"{nome}: nenhuma mensagem")
        except Exception as e:
            erros.append(f"{nome}: {type(e).__name__}: {str(e)[:200]}")
    raise ValueError("Não consegui baixar o chat desta live. Detalhes para o suporte: " + " | ".join(erros))


def chat_demo():
    rnd = random.Random(7)
    base = ["bora verdão", "que jogo travado", "juiz ladrão kkkk", "alguém vendo do trabalho?", "manda salve pro RJ",
            "esse lateral é ruim", "vamo palmeiras", "toca a bola", "kkkkkk o narrador", "cadê o ataque", "vai sair gol"]
    ev = {23: ["GOOOOOL", "GOL DO SOSA", "SOSA MONSTRO", "SOSEIRAS kkkk", "golaço", "PALMEIRAS 💚💚💚", "viu o Jailson comemorando kkkk"],
          41: ["VAR VAR VAR", "foi pênalti claro", "não foi nada", "cadê o var", "pênalti sim", "vergonha essa arbitragem"],
          67: ["GOOOOL", "DE NOVO O SOSA", "SOSEIRAS ATACA", "o banco enlouqueceu", "jailson pulando kkkk", "Sosa craque"],
          88: ["KKKKKKKK o narrador", "narrador caiu da cadeira", "clipa isso", "mandem o áudio do narrador", "o grito kkkk"]}
    out = []
    for m in range(100):
        e = ev.get(m) or ev.get(m - 1)
        n = rnd.randint(170, 230) if m in ev else 90 if (m - 1) in ev else rnd.randint(20, 38)
        for _ in range(n):
            out.append((m * 60 + rnd.random() * 60, rnd.choice(e) if e and rnd.random() < .8 else rnd.choice(base)))
    return sorted(out)


# ---------------- 2. picos (feito por código) ----------------
STOP = set("a o e é de da do das dos que pra para com um uma no na nos nas em por se eu ele ela isso esse essa ta tá to tô "
           "mas mais muito já ja não nao sim só so foi ser tem como q n me te ao aí ai la lá aqui tb tbm pq quem qual mesmo "
           "até cara mano né ne vai vou era sem seu sua meu minha the and".split())
EMOJI = re.compile("[\U0001F300-\U0001FAFF☀-➿]")


def palavras(textos, k=6):
    c = collections.Counter()
    for tx in textos:
        ws = set()
        for w in re.split(r"[^\w]+", tx.lower()):
            w = re.sub(r"(.)\1{2,}", r"\1", w)
            if re.fullmatch(r"k+", w):
                w = "kkk"
            if len(w) > 2 and w not in STOP and not w.isdigit():
                ws.add(w)
        c.update(ws)
    return c.most_common(k)


def analisar(msgs):
    n_min = int(max(t for t, _ in msgs) // 60) + 1
    por_min = [0] * n_min
    for t, _ in msgs:
        por_min[int(t // 60)] += 1
    med = statistics.median([x for x in por_min if x > 0]) or 1
    cand = []
    for i in range(n_min):
        base = max(statistics.median(por_min[max(0, i - 10):i + 11]), 1)
        if por_min[i] == max(por_min[max(0, i - 2):i + 3]) and por_min[i] / base >= 1.8 and por_min[i] >= max(5, med * 1.3):
            cand.append(i)
    if not cand:
        cand = [i for i in range(n_min) if por_min[i] > 0]
    cand.sort(key=lambda i: -por_min[i])
    picos = []
    for i in cand:
        if all(abs(i - p) >= 3 for p in picos):
            picos.append(i)
        if len(picos) == 6:
            break
    picos.sort()
    info = []
    for k, p in enumerate(picos, 1):
        tx = [m for t, m in msgs if p <= t // 60 <= p + 1]
        passo = max(1, len(tx) // 80)
        emo = collections.Counter(e for x in tx for e in EMOJI.findall(x)).most_common(4)
        info.append({"id": f"P{k}", "minuto": p, "msgs_no_minuto": por_min[p], "vezes_media": round(por_min[p] / med, 1),
                     "palavras": palavras(tx), "emojis": emo, "amostra": [x[:140] for x in tx[::passo][:80]]})
    return {"por_min": por_min, "total": len(msgs), "minutos": n_min,
            "media": round(len(msgs) / n_min, 1), "picos": info}


# ---------------- 3. IA ----------------
def montar_prompt(titulo, picos, manual):
    blocos = "\n\n".join(
        f"### {d['id']} · minuto {d['minuto']} da live · {d['msgs_no_minuto']} mensagens no minuto ({d['vezes_media']}x a média)\n"
        "Palavras mais repetidas (contadas por código): " + ", ".join(f"{w} ({n})" for w, n in d["palavras"]) + "\n"
        "Mensagens:\n" + "\n".join("- " + x for x in d["amostra"]) for d in picos)
    return f"""Você é analista de redes sociais de um canal de esportes que transmite jogos ao vivo no YouTube.
Live: "{titulo}"
Abaixo estão os PICOS do chat (minutos em que o número de mensagens explodiu), com as mensagens do público em cada pico. A contagem já foi feita por código: NÃO recalcule números.

MANUAL DE CADA REDE (siga à risca):
{manual}

TAREFA:
1. Para cada pico, diga o que PROVAVELMENTE aconteceu no jogo, com base só nas mensagens, e como o público reagiu. Se não der para saber, diga "não dá para saber pelo chat".
2. Sugira cortes para as redes do manual (1 ou 2 por rede). Cada corte aponta para um pico. Regra de título: sempre a palavra-chave buscável (time ou jogador) + um gancho tirado das palavras do próprio público.
3. Sugira 1 vídeo longo para o YouTube juntando os melhores picos.
4. Liste alertas: ofensas, ataques a pessoas, spam, ou informações que precisam ser checadas antes de postar.
Não invente fatos que não estejam nas mensagens. Seja específico e curto. Responda em português.

Responda SÓ com JSON neste formato:
{{"resumo":"2 frases","picos":[{{"pico":"P1","o_que_aconteceu":"...","reacao":"..."}}],"cortes":[{{"rede":"TikTok","pico":"P1","titulo":"...","gancho":"o que aparece nos 2 primeiros segundos","por_que":"..."}}],"video_longo":{{"titulo":"...","roteiro":["..."]}},"alertas":["..."]}}

PICOS:
{blocos}"""


def chamar_claude(prompt):
    body = {"model": CLAUDE_MODEL, "max_tokens": 4000, "messages": [{"role": "user", "content": prompt}]}
    h = {"x-api-key": CLAUDE_KEY, "anthropic-version": "2023-06-01", "content-type": "application/json"}
    for tentativa in range(3):
        r = requests.post("https://api.anthropic.com/v1/messages", json=body, headers=h, timeout=180)
        if r.status_code in (429, 500, 529) and tentativa < 2:
            time.sleep(8 * (tentativa + 1))
            continue
        if r.status_code != 200:
            return None, f"O Claude respondeu com erro {r.status_code}: {r.text[:300]}"
        return "".join(b.get("text", "") for b in r.json().get("content", []) if b.get("type") == "text"), None
    return None, "O Claude está sobrecarregado. Tente de novo em um minuto."


def chamar_ia(prompt):
    if CLAUDE_KEY:
        return chamar_claude(prompt)
    if not GEMINI_KEY:
        return None, "Sem chave de IA configurada no servidor (ANTHROPIC_API_KEY ou GEMINI_API_KEY). Os picos foram calculados; copie o texto de entrada e cole numa IA."
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    body = {"contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "temperature": 0.6}}
    for tentativa in range(3):
        r = requests.post(url, headers={"x-goog-api-key": GEMINI_KEY}, json=body, timeout=180)
        if r.status_code in (429, 500, 503) and tentativa < 2:
            time.sleep(8 * (tentativa + 1))
            continue
        if r.status_code != 200:
            return None, f"A IA respondeu com erro {r.status_code}: {r.text[:300]}"
        texto = "".join(p.get("text", "") for p in r.json()["candidates"][0]["content"]["parts"])
        return texto, None
    return None, "A IA está sobrecarregada. Tente de novo em um minuto."


# ---------------- processo completo ----------------
def processar(job_id, link, titulo_usuario, manual):
    job = JOBS[job_id]
    try:
        job["etapa"] = "Baixando o chat da live..."
        titulo, msgs = baixar_chat(link, job)
        if len(msgs) < 10:
            raise ValueError("Achei poucas mensagens. A live já terminou e tem replay do chat? Tente outra live.")
        titulo = titulo_usuario or titulo
        job["etapa"] = f"Contando {len(msgs):,} mensagens e achando os picos...".replace(",", ".")
        res = analisar(msgs)
        job["etapa"] = "A IA está lendo os picos..."
        prompt = montar_prompt(titulo, res["picos"], manual)
        saida, erro_ia = chamar_ia(prompt)
        ia = None
        if saida:
            try:
                ia = json.loads(saida[saida.index("{"):saida.rindex("}") + 1])
            except Exception:
                erro_ia = "A IA respondeu num formato inesperado. A resposta crua está abaixo."
        res.update({"id": job_id, "criado_em": time.time(), "titulo": titulo, "link": link,
                    "demo": link.strip().lower() == "demo", "ia": ia, "erro_ia": erro_ia,
                    "entrada_ia": prompt, "saida_ia": saida or ""})
        for p in res["picos"]:
            p["amostra"] = p["amostra"][:30]
        try:
            salvar(res)
        except Exception as e:
            res["aviso"] = f"A análise funcionou, mas não consegui salvar no histórico: {e}"
        job.update(status="pronto", etapa="Pronto", resultado=res)
    except Exception as e:
        msg = str(e) or type(e).__name__
        job.update(status="erro", etapa=msg)


# ---------------- rotas ----------------
class Pedido(BaseModel):
    link: str
    titulo: str = ""
    manual: str = ""


@app.post("/api/analisar")
def api_analisar(p: Pedido):
    if not p.link.strip():
        raise HTTPException(400, "Cole o link da live.")
    job_id = uuid.uuid4().hex[:12]
    JOBS[job_id] = {"status": "rodando", "etapa": "Começando..."}
    threading.Thread(target=processar, args=(job_id, p.link, p.titulo.strip(), p.manual.strip() or MANUAL_PADRAO),
                     daemon=True).start()
    return {"job": job_id}


@app.get("/api/status/{job_id}")
def api_status(job_id: str):
    if job_id not in JOBS:
        raise HTTPException(404, "Análise não encontrada.")
    return JOBS[job_id]


@app.get("/api/historico")
def api_historico():
    lista = []
    for x in listar():
        lista.append({k: x[k] for k in ("id", "criado_em", "titulo", "link", "total", "demo")} |
                     {"n_picos": len(x["picos"]), "com_ia": bool(x.get("ia"))})
    return lista


@app.get("/api/historico/{aid}")
def api_item(aid: str):
    x = pegar(aid)
    if not x:
        raise HTTPException(404, "Análise não encontrada.")
    return x


@app.delete("/api/historico/{aid}")
def api_apagar(aid: str):
    apagar(aid)
    return {"ok": True}


@app.get("/api/config")
def api_config():
    return {"manual": MANUAL_PADRAO, "ia_configurada": bool(GEMINI_KEY or CLAUDE_KEY), "ia": "claude" if CLAUDE_KEY else ("gemini" if GEMINI_KEY else ""), "banco": "supabase" if USA_SUPABASE else "local"}


@app.get("/")
def index():
    # aceita o index.html na raiz ou dentro da pasta static
    for caminho in (os.path.join(BASE, "index.html"), os.path.join(BASE, "static", "index.html")):
        if os.path.exists(caminho):
            return FileResponse(caminho)
    raise HTTPException(500, "Arquivo index.html não encontrado no servidor.")
