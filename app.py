"""Radar do Chat: cola o link de um vídeo do YouTube, o servidor lê os comentários pela API oficial,
acha os momentos mais citados e pede para a IA sugerir cortes por rede."""
import collections
import json
import os
import random
import re
import sqlite3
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

MANUAL_PADRAO = """TikTok: o que mais pesa é tempo assistido/taxa de conclusão e replays; depois compartilhamentos e salvamentos; likes pesam menos. Vertical 9:16, 15 a 45 s (clipes de 11-18 s completam mais). Gancho nos 3 primeiros segundos. SEO: a palavra-chave aparece no texto na tela nos 3 primeiros segundos, é falada logo no início e vai na primeira linha da legenda; 3 a 5 hashtags (uma ampla, uma de nicho).
Instagram Reels: tempo assistido, envios por alcance (mandar por DM; pesa 3 a 5x mais que like para alcançar quem não segue) e likes por alcance. Vertical 9:16, 15 a 60 s. Pensar em "manda pra aquele amigo que...". Conteúdo original.
YouTube Shorts: visualizado x deslizado (os primeiros segundos), loops e compartilhamentos. Vertical, até 60 s. Título com palavra-chave buscável (time ou jogador) + gancho.
YouTube (vídeo longo): taxa de clique (título + thumbnail), duração média/retenção e satisfação. Palavra-chave no começo do título e nas 2 primeiras linhas da descrição; 2 a 3 hashtags; capítulos na descrição (começa em 00:00, no mínimo 3, cada um com 10 s ou mais), que viram "momentos-chave" no Google.
X: respostas e conversa pesam muito mais que likes; postar em minutos; vídeo nativo curto + texto de reação ou pergunta que puxe resposta."""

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
# ---------------- 1. buscar vídeo e comentários (API oficial do YouTube) ----------------
YT_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
YT = "https://www.googleapis.com/youtube/v3"


def id_do_video(link):
    m = re.search(r"(?:v=|youtu\.be/|/live/|/shorts/|/embed/)([\w-]{11})", link) or re.fullmatch(r"\s*([\w-]{11})\s*", link)
    if not m:
        raise ValueError("Não reconheci esse link. Cole o link de um vídeo do YouTube, tipo https://www.youtube.com/watch?v=...")
    return m.group(1)


def duracao_iso(d):
    m = re.fullmatch(r"P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", d or "")
    if not m:
        return 0
    dd, h, mi, se = (int(x or 0) for x in m.groups())
    return dd * 86400 + h * 3600 + mi * 60 + se


def yt_get(caminho, params):
    params = dict(params, key=YT_KEY)
    r = requests.get(f"{YT}/{caminho}", params=params, timeout=30)
    if r.status_code == 200:
        return r.json()
    try:
        motivo = r.json()["error"]["errors"][0]["reason"]
    except Exception:
        motivo = str(r.status_code)
    textos = {"commentsDisabled": "Os comentários deste vídeo estão desativados. Tente outro vídeo.",
              "quotaExceeded": "A cota grátis da API do YouTube acabou por hoje. Tente amanhã.",
              "keyInvalid": "A chave da API do YouTube (YOUTUBE_API_KEY) está errada.",
              "accessNotConfigured": "A YouTube Data API v3 não está ativada no projeto do Google dessa chave.",
              "forbidden": "O YouTube não deixou ler os comentários deste vídeo.",
              "videoNotFound": "Vídeo não encontrado. Confira o link."}
    raise ValueError(textos.get(motivo, f"A API do YouTube respondeu com erro ({motivo})."))


def baixar_youtube(link, job, maximo=2000):
    if not YT_KEY:
        raise ValueError("Falta configurar a chave da API do YouTube (YOUTUBE_API_KEY) no servidor.")
    vid = id_do_video(link)
    job["etapa"] = "Buscando informações do vídeo..."
    itens = yt_get("videos", {"part": "snippet,contentDetails,statistics", "id": vid}).get("items", [])
    if not itens:
        raise ValueError("Vídeo não encontrado. Confira o link.")
    v = itens[0]
    st = v.get("statistics", {})
    info = {"id": vid, "titulo": v["snippet"].get("title", ""), "canal": v["snippet"].get("channelTitle", ""),
            "publicado": v["snippet"].get("publishedAt", ""), "duracao": duracao_iso(v.get("contentDetails", {}).get("duration")),
            "views": int(st.get("viewCount", 0)), "likes": int(st.get("likeCount", 0)), "n_comentarios": int(st.get("commentCount", 0))}
    coms, token = [], None
    while len(coms) < maximo:
        p = {"part": "snippet", "videoId": vid, "maxResults": 100, "order": "relevance", "textFormat": "plainText"}
        if token:
            p["pageToken"] = token
        d = yt_get("commentThreads", p)
        for it in d.get("items", []):
            sn = it["snippet"]["topLevelComment"]["snippet"]
            coms.append({"texto": sn.get("textOriginal") or sn.get("textDisplay", ""), "likes": int(sn.get("likeCount", 0)),
                         "respostas": int(it["snippet"].get("totalReplyCount", 0))})
        job["etapa"] = f"Lendo comentários... {len(coms):,}".replace(",", ".")
        token = d.get("nextPageToken")
        if not token:
            break
    return info, coms


def comentarios_demo():
    rnd = random.Random(7)
    info = {"id": "demo", "titulo": "EXEMPLO FICTÍCIO: MELHORES MOMENTOS PALMEIRAS 2 X 1 TOLUCA", "canal": "Canal de exemplo",
            "publicado": "", "duracao": 706, "views": 3600000, "likes": 98000, "n_comentarios": 4200}
    base = ["Avanti Palestra 💚", "que jogo sofrido", "o goleiro deles fechou tudo", "narração top demais", "vamo pro mundial",
            "time tá jogando muito", "juiz fraco", "alguém de 2027?", "manda o áudio do narrador kkkk", "cadê o VAR nesse lance"]
    mom = {137: ["{t} GOL DO SOSA 💚", "{t} Sociedade Esportiva Soseiras kkkk", "{t} que chute do Sosa", "{t} o Jailson comemorando no banco kkkk"],
           262: ["{t} isso foi pênalti claro", "{t} VAR roubou", "{t} não foi nada, simulou"],
           431: ["{t} SOSA DE NOVO", "{t} Soseiras ataca novamente", "{t} o banco inteiro invadiu kkk"],
           618: ["{t} o grito do narrador kkkkk", "{t} narrador caiu da cadeira", "{t} alguém clipa esse grito"]}
    coms = []
    for seg, frases in mom.items():
        for _ in range(rnd.randint(25, 60)):
            t = seg + rnd.randint(-3, 3)
            coms.append({"texto": rnd.choice(frases).format(t=f"{t // 60}:{t % 60:02d}"), "likes": int(rnd.paretovariate(1.2) * 3), "respostas": rnd.randint(0, 5)})
    for _ in range(450):
        coms.append({"texto": rnd.choice(base), "likes": int(rnd.paretovariate(1.4) * 2), "respostas": rnd.randint(0, 3)})
    rnd.shuffle(coms)
    return info, coms


# ---------------- 2. análise por código ----------------
STOP = set("a o e é de da do das dos que pra para com um uma no na nos nas em por se eu ele ela isso esse essa ta tá to tô "
           "mas mais muito já ja não nao sim só so foi ser tem como q n me te ao aí ai la lá aqui tb tbm pq quem qual mesmo "
           "até cara mano né ne vai vou era sem seu sua meu minha the and esse essa isso ele dele dela".split())
EMOJI = re.compile("[\U0001F300-\U0001FAFF☀-➿]")
MINUTAGEM = re.compile(r"(?<![\d:])(?:(\d{1,2}):)?(\d{1,2}):([0-5]\d)(?![\d:])")


def palavras(textos, k=6):
    c = collections.Counter()
    for tx in textos:
        ws = set()
        for w in re.split(r"[^\w]+", MINUTAGEM.sub(" ", tx.lower())):
            w = re.sub(r"(.)\1{2,}", r"\1", w)
            if re.fullmatch(r"k+", w):
                w = "kkk"
            if len(w) > 2 and w not in STOP and not w.isdigit():
                ws.add(w)
        c.update(ws)
    return c.most_common(k)


def fmt_tempo(s):
    s = int(s)
    return f"{s // 3600}:{s % 3600 // 60:02d}:{s % 60:02d}" if s >= 3600 else f"{s // 60}:{s % 60:02d}"


def analisar(info, coms):
    dur = info.get("duracao") or 0
    citacoes = []
    for i, c in enumerate(coms):
        vistos = set()
        for h, m, s in MINUTAGEM.findall(c["texto"]):
            seg = int(h or 0) * 3600 + int(m) * 60 + int(s)
            if (dur and seg > dur + 5) or seg in vistos:
                continue
            vistos.add(seg)
            citacoes.append((seg, i))
    fim = dur or (max((s for s, _ in citacoes), default=0) + 1)
    passo = 10 if fim <= 900 else 30 if fim <= 3600 else 60
    n = max(1, -(-fim // passo))
    linha = [0] * n
    por_bin = collections.defaultdict(set)
    for seg, i in citacoes:
        b = min(seg // passo, n - 1)
        por_bin[b].add(i)
    for b, ids in por_bin.items():
        linha[b] = len(ids)
    cand = [b for b in range(n) if linha[b] >= 2 and linha[b] == max(linha[max(0, b - 1):b + 2])]
    cand.sort(key=lambda b: -linha[b])
    escolhidos = []
    for b in cand:
        if all(abs(b - e) >= 2 for e in escolhidos):
            escolhidos.append(b)
        if len(escolhidos) == 6:
            break
    escolhidos.sort()
    momentos = []
    for k, b in enumerate(escolhidos, 1):
        ids = set().union(*(por_bin.get(x, set()) for x in (b - 1, b, b + 1)))
        cs = sorted((coms[i] for i in ids), key=lambda c: -c["likes"])
        momentos.append({"id": f"M{k}", "inicio": b * passo, "rotulo": fmt_tempo(b * passo), "citacoes": len(ids),
                         "likes": sum(c["likes"] for c in cs), "palavras": palavras([c["texto"] for c in cs]),
                         "amostra": [{"texto": c["texto"][:200], "likes": c["likes"]} for c in cs[:40]]})
    ordenados = sorted(coms, key=lambda c: -c["likes"])
    emo = collections.Counter(e for c in coms for e in EMOJI.findall(c["texto"])).most_common(8)
    com_min = len({i for _, i in citacoes})
    views = max(info.get("views") or 0, 1)
    n_com = info.get("n_comentarios") or len(coms)
    metricas = {"taxa_engajamento": round(100 * ((info.get("likes") or 0) + n_com) / views, 2),
                "likes_por_mil": round(1000 * (info.get("likes") or 0) / views, 1),
                "comentarios_por_mil": round(1000 * n_com / views, 2)}
    conversas = sorted((c for c in coms if c["respostas"] > 0), key=lambda c: -c["respostas"])[:6]
    return {"video": info, "total": len(coms), "passo": passo, "linha": linha, "momentos": momentos, "metricas": metricas,
            "conversas": [{"texto": c["texto"][:300], "likes": c["likes"], "respostas": c["respostas"]} for c in conversas],
            "com_minutagem": com_min, "pct_minutagem": round(100 * com_min / max(len(coms), 1), 1),
            "top_comentarios": [{"texto": c["texto"][:300], "likes": c["likes"], "respostas": c["respostas"]} for c in ordenados[:15]],
            "palavras": palavras([c["texto"] for c in coms], 15), "emojis": emo,
            "amostra_geral": [c["texto"][:200] for c in ordenados[15:215]]}


# ---------------- 3. IA ----------------
def montar_prompt(titulo, res, manual):
    v, mt = res["video"], res["metricas"]
    mom = "\n\n".join(
        f"### {m['id']} · {m['rotulo']} do vídeo · citado em {m['citacoes']} comentários ({m['likes']} likes somados)\n"
        "Palavras mais repetidas (contadas por código): " + ", ".join(f"{w} ({n})" for w, n in m["palavras"]) + "\n"
        "Comentários:\n" + "\n".join(f"- [{c['likes']} likes] {c['texto']}" for c in m["amostra"][:25]) for m in res["momentos"]) or "(nenhum momento citado com minutagem)"
    top = "\n".join(f"- [{c['likes']} likes, {c['respostas']} respostas] {c['texto']}" for c in res["top_comentarios"])
    conv = "\n".join(f"- [{c['respostas']} respostas] {c['texto']}" for c in res["conversas"]) or "(nenhuma)"
    amostra = "\n".join("- " + t for t in res["amostra_geral"][:150])
    return f"""Você é analista sênior de redes sociais e SEO de um canal de esportes brasileiro no YouTube.
Vídeo: "{titulo}" · canal {v.get('canal', '')} · {v.get('views', 0)} views · {v.get('likes', 0)} likes · {v.get('n_comentarios', 0)} comentários.
Métricas calculadas por código (NÃO recalcule): taxa de engajamento por views {mt['taxa_engajamento']}% · {mt['likes_por_mil']} likes a cada mil views · {mt['comentarios_por_mil']} comentários a cada mil views · {res['pct_minutagem']}% dos comentários lidos citam um minuto do vídeo.
Foram lidos {res['total']} comentários (os mais relevantes).

O QUE CADA ALGORITMO MAIS VALORIZA E O MANUAL DE CADA REDE (siga à risca):
{manual}

REGRAS DE SEO:
- Escolha UMA palavra-chave principal do jeito que o torcedor digita na busca (time, jogador, "gol do X", "X x Y melhores momentos") e 3 a 6 secundárias.
- YouTube: palavra-chave no começo do título; as 2 primeiras linhas da descrição contêm a principal e uma secundária; 2 a 3 hashtags.
- TikTok: palavra-chave no texto na tela dos 3 primeiros segundos, na primeira frase falada e na primeira linha da legenda; 3 a 5 hashtags.
- Não use palavra-chave que não tenha relação com o vídeo (sem clickbait enganoso).

TAREFA:
1. Para cada MOMENTO citado (M1, M2...), diga o que provavelmente acontece nele, só com base nos comentários, como o público reagiu e um título curto de capítulo (até 40 caracteres, com palavra-chave).
2. Liste de 3 a 5 TEMAS do público (piadas, apelidos, pedidos, críticas, perguntas), com um comentário de exemplo e por que importa para as redes.
3. Estime o SENTIMENTO geral dos comentários (percentuais positivo/neutro/negativo somando 100) e as principais emoções. Deixe claro que é estimativa.
4. Sugira cortes para as redes do manual (1 ou 2 por rede). Para cada corte: momento ou tema, título, gancho dos 3 primeiros segundos, texto na tela, duração sugerida, qual sinal do algoritmo ele busca (ex.: compartilhamento, replay, conversa) e notas de 0 a 5 para gancho, compartilhamento, replay e conversa, com base nos comentários.
5. Monte o pacote de SEO.
6. Sugira 1 vídeo longo para o YouTube.
7. Liste alertas: ofensas, ataques a pessoas, spam, ou informações que precisam ser checadas antes de postar.
Não invente fatos que não estejam nos comentários. Seja específico e curto. Responda em português.

Responda SÓ com JSON neste formato:
{{"resumo":"3 frases de análise, como num relatório","momentos":[{{"momento":"M1","o_que_aconteceu":"...","reacao":"...","titulo_capitulo":"..."}}],"temas":[{{"tema":"...","exemplo":"...","por_que":"..."}}],"sentimento":{{"positivo":60,"neutro":30,"negativo":10,"emocoes":["..."]}},"cortes":[{{"rede":"TikTok","momento":"M1 ou tema","titulo":"...","gancho":"...","texto_na_tela":"...","duracao":"15 s","sinal":"compartilhamento","notas":{{"gancho":4,"compartilhamento":5,"replay":3,"conversa":2}},"por_que":"..."}}],"seo":{{"palavra_chave":"...","secundarias":["..."],"titulo_youtube":"...","descricao_youtube":"2 linhas","hashtags_youtube":["#..."],"tags_youtube":["..."],"legenda_tiktok":"primeira linha","hashtags_tiktok":["#..."]}},"video_longo":{{"titulo":"...","roteiro":["..."]}},"alertas":["..."]}}

MOMENTOS CITADOS:
{mom}

COMENTÁRIOS COM MAIS LIKES:
{top}

COMENTÁRIOS QUE GERARAM MAIS CONVERSA (respostas):
{conv}

OUTROS COMENTÁRIOS (amostra):
{amostra}"""


def montar_capitulos(res, ia):
    """Capítulos válidos para a descrição do YouTube: começa em 00:00, no mínimo 3, cada um com 10 s ou mais."""
    dur = res["video"].get("duracao") or 0
    nomes = {m.get("momento"): m.get("titulo_capitulo") for m in (ia or {}).get("momentos", []) if m.get("titulo_capitulo")}
    caps = [(0, "Início")]
    for m in res["momentos"]:
        t = max(0, m["inicio"] - 5)
        if t - caps[-1][0] >= 10 and (not dur or dur - t >= 10):
            nome = nomes.get(m["id"]) or " ".join(w for w, _ in m["palavras"][:3]).capitalize()
            caps.append((t, nome))
    if len(caps) < 3:
        return []
    def fmt(t):
        if dur >= 3600:
            return f"{t // 3600}:{t % 3600 // 60:02d}:{t % 60:02d}"
        return f"{t // 60:02d}:{t % 60:02d}"
    return [f"{fmt(t)} {n}" for t, n in caps]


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
        return None, "Sem chave de IA configurada no servidor (ANTHROPIC_API_KEY ou GEMINI_API_KEY). A análise foi feita; copie o texto de entrada e cole numa IA."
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
        demo = link.strip().lower() == "demo"
        info, coms = comentarios_demo() if demo else baixar_youtube(link, job)
        if len(coms) < 5:
            raise ValueError("Este vídeo tem poucos comentários para analisar. Tente um vídeo com mais comentários.")
        titulo = titulo_usuario or info["titulo"]
        job["etapa"] = f"Analisando {len(coms):,} comentários...".replace(",", ".")
        res = analisar(info, coms)
        job["etapa"] = "A IA está lendo os comentários..."
        prompt = montar_prompt(titulo, res, manual)
        saida, erro_ia = chamar_ia(prompt)
        ia = None
        if saida:
            try:
                ia = json.loads(saida[saida.index("{"):saida.rindex("}") + 1])
            except Exception:
                erro_ia = "A IA respondeu num formato inesperado. A resposta crua está abaixo."
        res["capitulos"] = montar_capitulos(res, ia)
        res.update({"id": job_id, "criado_em": time.time(), "titulo": titulo, "link": link, "demo": demo,
                    "ia": ia, "erro_ia": erro_ia, "entrada_ia": prompt, "saida_ia": saida or ""})
        res.pop("amostra_geral", None)
        for m in res["momentos"]:
            m["amostra"] = m["amostra"][:15]
        try:
            salvar(res)
        except Exception as e:
            res["aviso"] = f"A análise funcionou, mas não consegui salvar no histórico: {e}"
        job.update(status="pronto", etapa="Pronto", resultado=res)
    except Exception as e:
        job.update(status="erro", etapa=str(e) or type(e).__name__)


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
        if "momentos" not in x:
            continue
        lista.append({k: x.get(k) for k in ("id", "criado_em", "titulo", "link", "total", "demo")} |
                     {"n_momentos": len(x["momentos"]), "com_ia": bool(x.get("ia")),
                      "taxa_engajamento": (x.get("metricas") or {}).get("taxa_engajamento")})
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
    return {"manual": MANUAL_PADRAO, "ia_configurada": bool(GEMINI_KEY or CLAUDE_KEY), "ia": "claude" if CLAUDE_KEY else ("gemini" if GEMINI_KEY else ""), "banco": "supabase" if USA_SUPABASE else "local", "youtube": bool(YT_KEY)}


@app.get("/")
def index():
    # aceita o index.html na raiz ou dentro da pasta static
    for caminho in (os.path.join(BASE, "index.html"), os.path.join(BASE, "static", "index.html")):
        if os.path.exists(caminho):
            return FileResponse(caminho)
    raise HTTPException(500, "Arquivo index.html não encontrado no servidor.")
