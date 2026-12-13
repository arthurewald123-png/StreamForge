"""Radar do Chat: cola o link de um vídeo do YouTube, o servidor lê os comentários pela API oficial,
acha os momentos mais citados e pede para a IA sugerir cortes por rede."""
import collections
import hashlib
import json
import math
import os
import random
import re
import sqlite3
import statistics
import threading
import time
import uuid

import requests
from datetime import datetime, timezone, timedelta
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
        return [r["dados"] for r in sb("GET", {"select": "dados", "id": "not.like.cap_*", "order": "criado_em.desc", "limit": "50"})]
    with db() as con:
        return [json.loads(d) for (d,) in con.execute("SELECT dados FROM analises WHERE id NOT LIKE 'cap_%' ORDER BY criado_em DESC LIMIT 50")]


def capturas_salvas():
    """Capturas de live guardadas no banco (para retomar se o servidor reiniciar)."""
    if USA_SUPABASE:
        return [r["dados"] for r in sb("GET", {"select": "dados", "id": "like.cap_*", "order": "criado_em.desc", "limit": "20"})]
    with db() as con:
        return [json.loads(d) for (d,) in con.execute("SELECT dados FROM analises WHERE id LIKE 'cap_%' ORDER BY criado_em DESC LIMIT 20")]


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
    detalhe = ""
    try:
        erro = r.json()["error"]
        detalhe = erro.get("message", "")[:200]
        motivo = (erro.get("errors") or [{}])[0].get("reason") or str(r.status_code)
    except Exception:
        motivo = str(r.status_code)
    textos = {"commentsDisabled": "Os comentários deste vídeo estão desativados. Tente outro vídeo.",
              "quotaExceeded": "A cota grátis da API do YouTube acabou por hoje. Tente amanhã.",
              "keyInvalid": "A chave da API do YouTube (YOUTUBE_API_KEY) está errada.",
              "accessNotConfigured": "A YouTube Data API v3 não está ativada no projeto do Google dessa chave.",
              "forbidden": "O YouTube não deixou ler os comentários deste vídeo.",
              "videoNotFound": "Vídeo não encontrado. Confira o link.",
              "liveChatEnded": "liveChatEnded: o chat dessa live não está mais no ar.",
              "liveChatDisabled": "O chat dessa live está desativado.",
              "liveChatNotFound": "Não achei o chat dessa live.",
              "rateLimitExceeded": "O YouTube pediu para ir mais devagar. Tente de novo em 1 minuto."}
    raise ValueError(textos.get(motivo, f"A API do YouTube respondeu com erro ({motivo}). {detalhe}".strip()))


def baixar_youtube(link, job, maximo=2000):
    if not YT_KEY:
        raise ValueError("Falta configurar a chave da API do YouTube (YOUTUBE_API_KEY) no servidor.")
    vid = id_do_video(link)
    job["etapa"] = "Buscando informações do vídeo..."
    itens = yt_get("videos", {"part": "snippet,contentDetails,statistics,liveStreamingDetails", "id": vid}).get("items", [])
    if not itens:
        raise ValueError("Vídeo não encontrado. Confira o link.")
    v = itens[0]
    st = v.get("statistics", {})
    info = {"id": vid, "titulo": v["snippet"].get("title", ""), "canal": v["snippet"].get("channelTitle", ""),
            "publicado": v["snippet"].get("publishedAt", ""), "duracao": duracao_iso(v.get("contentDetails", {}).get("duration")),
            "views": int(st.get("viewCount", 0)), "likes": int(st.get("likeCount", 0)), "n_comentarios": int(st.get("commentCount", 0)),
            "canal_id": v["snippet"].get("channelId", ""), "publicado_ts": ts(v["snippet"].get("publishedAt")), "live": bool(v.get("liveStreamingDetails", {}).get("actualStartTime"))}
    coms, token = [], None
    while len(coms) < maximo:
        p = {"part": "snippet", "videoId": vid, "maxResults": 100, "order": "relevance", "textFormat": "plainText"}
        if token:
            p["pageToken"] = token
        d = yt_get("commentThreads", p)
        for it in d.get("items", []):
            sn = it["snippet"]["topLevelComment"]["snippet"]
            coms.append({"texto": sn.get("textOriginal") or sn.get("textDisplay", ""), "likes": int(sn.get("likeCount", 0)),
                         "respostas": int(it["snippet"].get("totalReplyCount", 0)), "quando": ts(sn.get("publishedAt"))})
        job["etapa"] = f"Lendo comentários... {len(coms):,}".replace(",", ".")
        token = d.get("nextPageToken")
        if not token:
            break
    return info, coms


def ts(iso):
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def formato_de(dur, live):
    if live:
        return "live"
    return "curto" if dur and dur <= 180 else "longo"


def normalizar_video(v):
    st, sn = v.get("statistics", {}), v.get("snippet", {})
    dur = duracao_iso(v.get("contentDetails", {}).get("duration"))
    return {"id": v["id"], "titulo": sn.get("title", ""), "publicado": ts(sn.get("publishedAt")), "duracao": dur,
            "views": int(st.get("viewCount", 0)), "likes": int(st.get("likeCount", 0)), "comentarios": int(st.get("commentCount", 0)),
            "formato": formato_de(dur, bool(v.get("liveStreamingDetails", {}).get("actualStartTime")))}


def buscar_canal(canal_id, job):
    """Últimos 50 vídeos do canal (3 unidades de cota). Serve de régua para comparar o vídeo."""
    job["etapa"] = "Comparando com os últimos vídeos do canal..."
    ch = yt_get("channels", {"part": "contentDetails,statistics", "id": canal_id}).get("items", [])
    if not ch:
        return None
    uploads = ch[0]["contentDetails"]["relatedPlaylists"]["uploads"]
    stc = ch[0].get("statistics", {})
    ids = [it["contentDetails"]["videoId"] for it in
           yt_get("playlistItems", {"part": "contentDetails", "playlistId": uploads, "maxResults": 50}).get("items", [])]
    vids = yt_get("videos", {"part": "snippet,contentDetails,statistics,liveStreamingDetails", "id": ",".join(ids)}).get("items", []) if ids else []
    return {"inscritos": None if stc.get("hiddenSubscriberCount") else int(stc.get("subscriberCount", 0)),
            "videos": [normalizar_video(v) for v in vids]}


def sugestoes_busca(termo):
    """O que as pessoas digitam na busca do YouTube (autocomplete público). Não é volume de busca."""
    try:
        r = requests.get("https://suggestqueries.google.com/complete/search",
                         params={"client": "firefox", "ds": "yt", "hl": "pt-BR", "gl": "br", "q": termo}, timeout=8)
        try:
            dados = json.loads(r.content.decode("utf-8"))
        except UnicodeDecodeError:
            dados = json.loads(r.content.decode("latin-1"))
        return [x for x in dados[1] if isinstance(x, str)][:10]
    except Exception:
        return []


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
    agora = time.time()
    info["publicado_ts"] = agora - 3 * 86400
    for c in coms:
        c["quando"] = info["publicado_ts"] + rnd.expovariate(1 / 30000)
    rnd.shuffle(coms)
    return info, coms


def canal_demo():
    rnd = random.Random(11)
    agora = time.time()
    vids = [{"id": "demo", "titulo": "EXEMPLO FICTÍCIO: MELHORES MOMENTOS PALMEIRAS 2 X 1 TOLUCA", "publicado": agora - 3 * 86400,
             "duracao": 706, "views": 3600000, "likes": 98000, "comentarios": 4200, "formato": "longo"}]
    nomes = ["MELHORES MOMENTOS {a} X {b}", "GOLS DE {a} X {b}", "{a} X {b} | AO VIVO", "O GRITO DO NARRADOR EM {a} X {b}"]
    times = ["FLAMENGO", "CORINTHIANS", "SÃO PAULO", "SANTOS", "GRÊMIO", "INTER", "VASCO", "BOTAFOGO", "PSG", "REAL MADRID"]
    for k in range(49):
        f = rnd.choice(["longo", "longo", "curto", "live"])
        a, b = rnd.sample(times, 2)
        views = int(rnd.lognormvariate(13.6 if f == "longo" else 12.8 if f == "curto" else 14.2, 0.7))
        vids.append({"id": f"d{k}", "titulo": "EXEMPLO: " + rnd.choice(nomes).format(a=a, b=b), "publicado": agora - (k + 4) * 86400 * rnd.uniform(0.6, 1.0),
                     "duracao": 50 if f == "curto" else 700 if f == "longo" else 9000, "views": views,
                     "likes": int(views * rnd.uniform(0.015, 0.04)), "comentarios": int(views * rnd.uniform(0.0005, 0.002)), "formato": f})
    return {"inscritos": 22000000, "videos": vids}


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
    if momentos:
        mc, ml = max(m["citacoes"] for m in momentos), max(max(m["likes"] for m in momentos), 1)
        for m in momentos:
            m["prioridade"] = round(100 * (0.6 * m["citacoes"] / mc + 0.4 * m["likes"] / ml))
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
            "bigramas": bigramas([c["texto"] for c in coms]), "sinais": sinais([dict(c, t=minuto_citado(c["texto"])) for c in coms]), "nomes": nomes(coms),
            "ritmo": ritmo(coms, info.get("publicado_ts")),
            "amostra_geral": [c["texto"][:200] for c in ordenados[15:215]]}


# ---------- sinais de demanda (classificados por regras, não pela IA) ----------
SINAIS = {
    "perguntas": ("Perguntas", re.compile(r"\?|^\s*(qual|quem|quando|onde|como|por ?qu[eê]|cad[eê]|algu[eé]m sabe)\b", re.I)),
    "pedidos": ("Pedidos de conteúdo", re.compile(r"\b(fa[zç]a?m?|posta[m]?|postem|mand[ae]m?|solt[ae]m?|bot[ae]m?|coloc[ae]m?|coloquem|traz|tragam|queremos|queria|quero ver|parte 2|pfv|por favor|precisamos de)\b", re.I)),
    "humor": ("Humor e memes", re.compile(r"k{3,}|rs{2,}|haha|😂|🤣|💀", re.I)),
    "rever": ("Voltaram para rever", re.compile(r"(algu[eé]m|quem).{0,15}20\d\d|\b(revendo|voltei|vim (ver|rever)|n[aã]o canso de (ver|assistir)|assisti \d+ vezes)\b", re.I)),
    "transmissao": ("Sobre narração e transmissão", re.compile(r"\b(narra[cç][aã]o|narrador|delay|[aá]udio|transmiss[aã]o|c[aâ]mera|travando|travou|an[uú]ncios?|propagandas?|qualidade)\b", re.I)),
}


def minuto_citado(texto):
    m = MINUTAGEM.search(texto)
    return int(m.group(1) or 0) * 3600 + int(m.group(2)) * 60 + int(m.group(3)) if m else None


def sinais(coms):
    out = []
    for chave, (nome, rx) in SINAIS.items():
        cs = [c for c in coms if rx.search(c["texto"]) and not (chave == "perguntas" and SINAIS["rever"][1].search(c["texto"]))]
        cs.sort(key=lambda c: (-c["likes"], c.get("t") if c.get("t") is not None else 10 ** 9))
        exemplos, vistos = [], set()
        for c in cs:  # até 80 mensagens diferentes, cada uma com o horário (no vídeo/live) em que foi escrita ou que cita
            k = re.sub(r"(.)\1{2,}", r"\1\1", c["texto"].strip().lower())
            if k in vistos:
                continue
            vistos.add(k)
            exemplos.append({"texto": c["texto"][:220], "likes": c["likes"], "t": c.get("t")})
            if len(exemplos) == 80:
                break
        out.append({"chave": chave, "nome": nome, "n": len(cs), "pct": round(100 * len(cs) / max(len(coms), 1), 1),
                    "likes": sum(c["likes"] for c in cs), "exemplos": exemplos})
    return out


def bigramas(textos, k=12):
    c = collections.Counter()
    for tx in textos:
        ws = []
        for w in re.split(r"[^\w]+", MINUTAGEM.sub(" ", tx.lower())):
            w = re.sub(r"(.)\1{2,}", r"\1", w)
            ws.append(w if (len(w) > 2 and w not in STOP and not w.isdigit() and not re.fullmatch(r"k+", w)) else None)
        c.update({f"{a} {b}" for a, b in zip(ws, ws[1:]) if a and b and a != b})
    return [(p, n) for p, n in c.most_common(k) if n >= 3]


def nomes(coms, k=10):
    """Nomes próprios mais citados (jogadores, times, narradores): palavras que o público escreve com maiúscula no meio da frase."""
    cap, tot = collections.Counter(), collections.Counter()
    for c in coms:
        toks = re.findall(r"[A-Za-zÀ-ÿ]{3,}", MINUTAGEM.sub(" ", c["texto"]))
        vt, vc = set(), set()
        for i, w in enumerate(toks):
            lw = w.lower()
            if lw in STOP or lw in GENERICOS or i == 0 or w.isupper():
                continue  # 1ª palavra e TUDO MAIÚSCULO não dizem se é nome
            vt.add(lw)
            if w[0].isupper():
                vc.add(lw)
        tot.update(vt)
        cap.update(vc)
    out = [(w.capitalize(), tot[w]) for w in tot if tot[w] >= 5 and cap[w] / tot[w] >= 0.5]
    return sorted(out, key=lambda x: -x[1])[:k]


def ritmo(coms, publicado):
    """Quanto da conversa (entre os comentários lidos) aconteceu nas primeiras horas."""
    hs = sorted((c["quando"] - publicado) / 3600 for c in coms if c.get("quando") and publicado and c["quando"] >= publicado)
    if len(hs) < 20:
        return None
    pct = lambda h: round(100 * sum(1 for x in hs if x <= h) / len(hs), 1)
    return {"n": len(hs), "h1": pct(1), "h6": pct(6), "h24": pct(24), "d7": pct(168), "metade_h": round(hs[len(hs) // 2], 1)}


# ---------- comparação com o próprio canal (régua tipo "outlier score") ----------
BR = timezone(timedelta(hours=-3))
DIAS = ["segunda", "terça", "quarta", "quinta", "sexta", "sábado", "domingo"]
PERIODOS = [(0, 6, "madrugada"), (6, 12, "manhã"), (12, 18, "tarde"), (18, 24, "noite")]
NOME_FMT = {"longo": "vídeos longos", "curto": "vídeos curtos (até 3 min)", "live": "lives"}


def comparar(info, canal, agora=None):
    if not canal or not canal.get("videos"):
        return None
    agora = agora or time.time()
    vids = [dict(v) for v in canal["videos"] if v.get("publicado")]
    alvo = next((v for v in vids if v["id"] == info["id"]), None)
    if not alvo:
        alvo = {"id": info["id"], "titulo": info["titulo"], "publicado": info.get("publicado_ts"), "duracao": info.get("duracao"),
                "views": info["views"], "likes": info["likes"], "comentarios": info["n_comentarios"],
                "formato": formato_de(info.get("duracao"), info.get("live"))}
        if alvo["publicado"]:
            vids.append(alvo)
    for v in vids:
        v["dias"] = max((agora - v["publicado"]) / 86400, 1)  # menos de 1 dia contaria como 1 dia, senão o ritmo fica inflado
        v["vpd"] = v["views"] / v["dias"]
        v["eng"] = 100 * (v["likes"] + v["comentarios"]) / max(v["views"], 1)
    if "vpd" not in alvo:
        alvo.update(dias=1.0, vpd=alvo["views"], eng=100 * (alvo["likes"] + alvo["comentarios"]) / max(alvo["views"], 1))
    fmt = alvo["formato"]
    mesmos = [v for v in vids if v["formato"] == fmt]
    base = [v for v in mesmos if v["id"] != alvo["id"]]
    res = {"formato": fmt, "nome_formato": NOME_FMT[fmt], "n_canal": len(vids), "n_base": len(base), "inscritos": canal.get("inscritos"),
           "titulo_chars": len(alvo["titulo"] or ""), "dias_no_ar": round(alvo.get("dias", 0), 1)}
    if len(base) < 5:
        res["aviso"] = f"Poucos {NOME_FMT[fmt]} recentes no canal para comparar (mínimo 5)."
        return res
    med_v = statistics.median(v["views"] for v in base)
    med_vpd = statistics.median(v["vpd"] for v in base)
    med_eng = statistics.median(v["eng"] for v in base)
    res.update({"mediana_views": int(med_v), "mediana_vpd": int(med_vpd), "mediana_eng": round(med_eng, 2),
                "outlier": round(alvo["views"] / max(med_v, 1), 2), "ritmo_rel": round(alvo["vpd"] / max(med_vpd, 1), 2),
                "eng_rel": round(alvo["eng"] / max(med_eng, 0.01), 2), "eng": round(alvo["eng"], 2), "vpd": int(alvo["vpd"])})
    for v in mesmos:
        v["x"] = round(v["views"] / max(med_v, 1), 2)
    linha = lambda v: {"titulo": v["titulo"][:110], "views": v["views"], "x": v["x"], "eng": round(v["eng"], 2),
                       "data": datetime.fromtimestamp(v["publicado"], BR).strftime("%d/%m"), "alvo": v["id"] == alvo["id"]}
    rank = sorted(mesmos, key=lambda v: -v["x"])
    res["melhores"] = [linha(v) for v in rank[:5]]
    res["piores"] = [linha(v) for v in rank[-3:][::-1]]
    res["posicao"] = 1 + [v["id"] for v in rank].index(alvo["id"]) if alvo in rank else None
    res["formatos"] = [{"formato": NOME_FMT[f], "n": len(g), "pct": round(100 * len(g) / len(vids)), "mediana": int(statistics.median(x["views"] for x in g))}
                       for f in ("longo", "curto", "live") for g in [[v for v in vids if v["formato"] == f]] if g]
    def agrupa(chave):
        grupos = collections.defaultdict(list)
        for v in mesmos:
            grupos[chave(datetime.fromtimestamp(v["publicado"], BR))].append(v["x"])
        return sorted(({"nome": k, "n": len(xs), "mediana_x": round(statistics.median(xs), 2)} for k, xs in grupos.items() if len(xs) >= 3),
                      key=lambda g: -g["mediana_x"])
    res["por_dia"] = agrupa(lambda d: DIAS[d.weekday()])
    res["por_periodo"] = agrupa(lambda d: next(n for a, b, n in PERIODOS if a <= d.hour < b))
    top = rank[:max(3, len(rank) // 4)]
    res["titulos_top_chars"] = round(statistics.mean(len(v["titulo"]) for v in top))
    return res


# ---------------- 3. IA ----------------
def bloco_momento(m, chat):
    pal = ", ".join(f"{w} ({n})" for w, n in m["palavras"])
    if chat:
        dist = ", ".join(f"{w} ({n})" for w, n in m.get("distintas", [])) or "(nenhuma)"
        msgs = "\n".join(f"- {c['texto']}" for c in m["amostra"][:30])
        narr = ""
        if m.get("narracao"):
            narr = (f"\nO QUE A NARRAÇÃO DISSE NESSE TRECHO (transcrição automática, pode ter erros): " + " / ".join(m["narracao"])
                    + (f"\nEventos detectados na narração: {', '.join(m['eventos'])}" if m.get("eventos") else ""))
        return (f"### {m['id']} · minuto {m['rotulo']} da live · {m['citacoes']} mensagens no pico ({m.get('acima', '?')}x o normal do chat)\n"
                f"Palavras mais repetidas: {pal}\nPalavras que explodiram só neste pico: {dist}{narr}\nMensagens:\n{msgs}")
    coms = "\n".join(f"- [{c['likes']} likes] {c['texto']}" for c in m["amostra"][:25])
    return (f"### {m['id']} · {m['rotulo']} do vídeo · citado em {m['citacoes']} comentários ({m['likes']} likes somados)\n"
            f"Palavras mais repetidas (contadas por código): {pal}\nComentários:\n{coms}")


def linha_do_tempo(res):
    ev = [x for x in res.get("narracao") or [] if x.get("eventos")]
    chat_ev = "".join(f"- {e['rotulo']} [{e['evento']}] {e['n']} mensagens ({e['pct']}% do minuto), ex.: {e['exemplo'][:80]}\n"
                      for e in res.get("eventos_chat") or [])
    pre = ("LANCES DETECTADOS NO CHAT (muita gente escrevendo a mesma coisa no mesmo minuto; horário = primeiras reações):\n"
           + chat_ev + "\n") if chat_ev else ""
    if not ev:
        return pre
    linhas = "\n".join(f"- {fmt_tempo(x['t'])} [{', '.join(x['eventos'])}] {x['texto'][:160]}" for x in ev[-40:])
    return pre + ("LANCES DETECTADOS NA NARRAÇÃO (transcrição automática do áudio da live; use para saber O QUE aconteceu em cada pico "
            "e para dar prioridade a cortes de lances confirmados):\n" + linhas + "\n\n")


def texto_avaliacao(res):
    """Instruções da avaliação qualitativa (40%), adaptadas à categoria da live."""
    if res.get("fonte") != "chat":
        return ""
    cat = res.get("categoria", "auto")
    cats = [cat] if cat in CATEGORIAS else list(CATEGORIAS)
    crit = "\n".join(f"  [{CATEGORIAS[k][0]}] " + "; ".join(f"{NOMES[c]}: {d}" for c, d in CATEGORIAS[k][1].items()) for k in cats)
    aud = res.get("audiencia") or {}
    quedas = "; ".join(f"{q['rotulo']} −{q['saiu']} pessoas" for q in (aud.get("saidas_top") or [])[:5]) or "(sem dados de audiência)"
    frios = "; ".join(f"{v['rotulo']} ({v['msgs']} msgs)" for v in (res.get("vales10") or [])[:5]) or "(sem dados)"
    quentes = "; ".join(f"{v['rotulo']} ({v['msgs']} msgs)" for v in (res.get("picos10") or [])[:5]) or "(sem dados)"
    narr = "SIM: há trechos da narração transcritos acima." if res.get("narracao") else "NÃO: a narração não foi ouvida; avalie só pelo que o chat revela e seja conservador (notas perto de 5 quando não houver evidência)."
    return f"""AVALIAÇÃO QUALITATIVA DA LIVE (vale 40% da nota; o código calcula os outros 60% com números):
Categoria: {"escolhida pelo usuário: " + CATEGORIAS[cat][0] if cat in CATEGORIAS else "não informada; escolha a mais adequada entre: " + ", ".join(CATEGORIAS)}
Critérios (0 a 10 cada; 5 = normal, sem destaque):
{crit}
Narração ouvida? {narr}
Momentos de chat mais quente: {quentes}
Momentos de chat mais frio: {frios}
Maiores saídas de público: {quedas}
Regras: críticas a jogador, time, árbitro ou resultado NÃO são críticas à transmissão e não podem baixar a nota; nunca dê nota sem justificativa; cite uma evidência real (mensagem do chat, trecho da narração ou número) para cada nota; sem evidência, fique perto de 5; não confunda quantidade de mensagens com qualidade; não penalize audiência pequena; não invente o que não está nos dados.

"""


def texto_sobre_live(res):
    cs, reps = res.get("sobre_live_cand") or ([], [])
    if not cs:
        return "MENSAGENS SOBRE A TRANSMISSÃO/CANAL: nenhuma encontrada.\n\n"
    return ("MENSAGENS QUE PODEM FALAR DA TRANSMISSÃO / DO CANAL (numeradas; filtro por palavras, então algumas falam do jogo):\n"
            + "\n".join(f"[{i}] {t}" + (f" (x{r})" if r > 1 else "") for i, (t, r) in enumerate(zip(cs, reps))) + "\n\n")


def texto_candidatos(res):
    cs = res.get("candidatos") or []
    if not cs:
        return "CANDIDATOS A CORTE COM MINUTAGEM: nenhum (não houve lance nem pico forte o bastante).\n\n"
    linhas = "\n".join(
        f"- {c['id']} · {c['rotulo']} · lance: {c['lance']}{(' (' + ', '.join(c['eventos']) + ')') if c['eventos'] else ''}"
        f" · chat {c['acima']}x o normal · nota {c['nota']}" + (f" · confirmado por: {', '.join(c['confirmado_por'])}" if c.get('confirmado_por') else "")
        + (f" · no chat: {'; '.join(c['chat_ev'])}" if c.get('chat_ev') else "") + (f" · narração: {' / '.join(c['narracao'])[:220]}" if c['narracao'] else "")
        for c in cs)
    return ("CANDIDATOS A CORTE COM MINUTAGEM (montados pelo código juntando narração e chat; o tempo conta do início da live/vídeo):\n"
            + linhas + "\n\n")


def linha_metricas(res):
    mt = res["metricas"]
    if res.get("fonte") == "chat":
        return (f"{mt['msgs_por_minuto']} mensagens por minuto em média · pico de {mt['pico_por_minuto']} mensagens em um minuto · "
                f"{mt['minutos']} minutos capturados · {mt['superchats']} Super Chats.")
    return (f"taxa de engajamento por views {mt['taxa_engajamento']}% · {mt['likes_por_mil']} likes a cada mil views · "
            f"{mt['comentarios_por_mil']} comentários a cada mil views · {res['pct_minutagem']}% dos comentários lidos citam um minuto do vídeo.")


def forca_material(res):
    """Mede, por código, se há material forte para cortes. Evita a IA forçar ideia onde não tem."""
    ms = res.get("momentos") or []
    if res.get("fonte") == "chat":
        mpm = (res.get("metricas") or {}).get("msgs_por_minuto", 0)
        melhor = max(ms, key=lambda m: m.get("acima", 0), default=None)
        acima, vol = (melhor.get("acima", 0), melhor["citacoes"]) if melhor else (0, 0)
        if melhor and acima >= 3 and vol >= 150:
            nivel = "forte"
        elif melhor and acima >= 2 and vol >= 60:
            nivel = "médio"
        else:
            nivel = "fraco"
        motivo = (f"{res['total']} mensagens, média de {mpm} por minuto; maior pico: "
                  + (f"{vol} mensagens em 3 min, {acima}x o normal" if melhor else "nenhum pico acima do normal"))
        fortes = {"GOL", "PÊNALTI", "CARTÃO VERMELHO", "NA TRAVE", "DEFESA"}
        confirmados = sorted({e for m in ms for e in m.get("eventos", []) if e in fortes and m.get("acima", 0) >= 1.5})
        if confirmados:
            motivo += f"; a narração confirma lance forte em pico: {', '.join(confirmados)}"
            nivel = {"fraco": "médio", "médio": "forte"}.get(nivel, nivel)
        min_ideia = max(8, int(res["total"] * 0.03))
    else:
        top_m = max((m["citacoes"] for m in ms), default=0)
        top_l = max((c["likes"] for c in res.get("top_comentarios", [])), default=0)
        if top_m >= 30 or top_l >= 1000:
            nivel = "forte"
        elif top_m >= 10 or top_l >= 200:
            nivel = "médio"
        else:
            nivel = "fraco"
        motivo = f"{res['total']} comentários lidos; momento mais citado: {top_m} comentários; comentário com mais likes: {top_l}"
        min_ideia = max(5, int(res["total"] * 0.02))
    regra = {"forte": "pode sugerir cortes para os momentos fortes (no máximo 2 por rede, só nas redes certas).",
             "médio": "no máximo 2 cortes NO TOTAL, só do melhor momento, e só se ele cumprir a regra abaixo.",
             "fraco": "o padrão é NENHUM corte. Só sugira 1 se houver um lance visual inegável citado várias vezes."}[nivel]
    return {"nivel": nivel, "motivo": motivo, "regra": regra, "min_ideia": min_ideia}


def montar_prompt(titulo, res, manual):
    v, mt = res["video"], res["metricas"]
    forca = res["forca"] = forca_material(res)
    chat = res.get("fonte") == "chat"
    mom = "\n\n".join(bloco_momento(m, chat) for m in res["momentos"]) or "(nenhum momento encontrado)"
    top = "\n".join(f"- [{c['likes']} likes, {c['respostas']} respostas] {c['texto']}" for c in res["top_comentarios"])
    conv = "\n".join(f"- [{c['respostas']} respostas] {c['texto']}" for c in res["conversas"]) or "(nenhuma)"
    amostra = "\n".join("- " + t for t in res["amostra_geral"][:150])
    sin = "\n".join(f"- {x['nome']}: {x['n']} comentários ({x['pct']}%), {x['likes']} likes somados. Exemplos: "
                    + " | ".join(e["texto"][:120] for e in x["exemplos"][:3]) for x in res["sinais"] if x["n"])
    big = ", ".join(f"{p} ({n})" for p, n in res["bigramas"]) or "(nenhuma)"
    bus = "\n".join(f"- \"{b['termo']}\": " + "; ".join(b["sugestoes"]) for b in res.get("buscas", [])) or "(não consegui buscar)"
    rt = res.get("ritmo")
    rit = f"{rt['h24']}% dos comentários lidos chegaram nas primeiras 24 h; metade chegou em {rt['metade_h']} h." if rt else "(sem dados de horário)"
    return f"""Você é analista sênior de redes sociais e SEO de um canal de esportes brasileiro no YouTube.
Vídeo: "{titulo}" · canal {v.get('canal', '')} · {v.get('views', 0)} views · {v.get('likes', 0)} likes · {v.get('n_comentarios', 0)} comentários.
Métricas calculadas por código (NÃO recalcule): {linha_metricas(res)}
{"ATENÇÃO: os dados abaixo são MENSAGENS DO CHAT AO VIVO capturadas durante a transmissão (não são comentários do vídeo). MOMENTOS = minutos da live em que o chat explodiu acima do normal; o minuto conta do início da live. Nos 'comentários com mais likes', o número é quantas vezes a mesma mensagem se repetiu." if chat else ""}
Foram lidos {res['total']} {"mensagens do chat" if chat else "comentários (os mais relevantes)"}.
Ritmo da conversa: {rit}

DESEMPENHO CONTRA O PRÓPRIO CANAL (calculado por código, NÃO recalcule):
{texto_canal(res.get('canal'))}

O QUE AS PESSOAS DIGITAM NA BUSCA DO YOUTUBE (autocomplete real; use para escolher palavras-chave; não é volume):
{bus}

{linha_do_tempo(res)}{texto_candidatos(res)}{texto_sobre_live(res)}{texto_avaliacao(res)}SINAIS DE DEMANDA NOS COMENTÁRIOS (classificados por regras de texto):
{sin}
Pares de palavras mais repetidos: {big}
Nomes mais citados: {", ".join(f"{n} ({k})" for n, k in res["nomes"]) or "(nenhum)"}

O QUE CADA ALGORITMO MAIS VALORIZA E O MANUAL DE CADA REDE (siga à risca):
{manual}

REGRAS DE SEO:
- Escolha UMA palavra-chave principal do jeito que o torcedor digita na busca (time, jogador, "gol do X", "X x Y melhores momentos") e 3 a 6 secundárias.
- YouTube: palavra-chave no começo do título; as 2 primeiras linhas da descrição contêm a principal e uma secundária; 2 a 3 hashtags.
- TikTok: palavra-chave no texto na tela dos 3 primeiros segundos, na primeira frase falada e na primeira linha da legenda; 3 a 5 hashtags.
- Não use palavra-chave que não tenha relação com o vídeo (sem clickbait enganoso).

FORÇA DO MATERIAL (medida pelo código): {forca['nivel'].upper()} · {forca['motivo']}
Regra de quantidade: {forca['regra']}

SEJA EXIGENTE. Você é avaliado por NÃO desperdiçar o tempo do time com cortes que não vão engajar.
Só vira CORTE um momento que tenha AO MESMO TEMPO:
 (a) um acontecimento VISUAL e que se entende sozinho em poucos segundos (gol, defesa, lance bizarro, briga, reação do narrador/comentarista, comemoração, fala marcante), e
 (b) prova nos dados: pico claro no chat/comentários OU comentários com muitos likes falando DAQUILO.
NÃO são material de corte: cumprimentos ("boa noite", "salve"), conversa sobre apostas/odds, spam e golpes, perguntas soltas, debate técnico sem lance marcante, reclamação genérica, mensagens de pouca gente.
Se não houver nada que cumpra (a) e (b), devolva "cortes": [] e explique no "veredito". Dizer "não vale corte" é uma resposta CERTA e valiosa.
Nunca sugira o mesmo corte reescrito para várias redes só para preencher: indique só as redes onde aquele formato realmente funciona.

TAREFA:
1. VEREDITO: vale ou não vale fazer corte deste material? Explique em 1 frase com números dos dados e diga o que faltou (se faltou).
2. Para cada MOMENTO (M1, M2...), diga o que provavelmente aconteceu, só com base nas mensagens, como o público reagiu, um título curto de capítulo (até 40 caracteres) e se ele "vale_corte" (true/false).
3. Liste até 4 TEMAS do público que realmente apareceram em várias mensagens (com exemplo e contagem aproximada). Pode ser menos.
4. SENTIMENTO estimado (positivo/neutro/negativo somando 100) e emoções. É estimativa.
5. CORTES: só os que passaram na regra acima. Para cada um: rede, momento, título, gancho dos 3 primeiros segundos, texto na tela, duração, sinal do algoritmo buscado, notas 0-5 (gancho, compartilhamento, replay, conversa), "evidencia" (número + uma mensagem real que prova) e "confianca" (alta ou média; se seria baixa, não sugira).
6. Pacote de SEO (sempre útil para o vídeo/VOD, mesmo sem cortes).
7. VÍDEO LONGO: só se os dados sustentarem um tema forte; senão "video_longo": null. Roteiro em tópicos, SEM inventar minutagens.
8. DIAGNÓSTICO: 2 a 3 frases sobre o desempenho contra o canal, usando os números dados.
9. PRÓXIMOS CONTEÚDOS: só ideias sustentadas por pelo menos {forca['min_ideia']} mensagens sobre o mesmo assunto; pode ser lista vazia. Diga quantas mensagens sustentam cada uma.
10. ALERTAS: ofensas, ataques, spam/golpe, apostas, informações a checar.
12. SOBRE A LIVE: entre as MENSAGENS SOBRE A TRANSMISSÃO numeradas, diga pelos números quais ELOGIAM e quais CRITICAM a PRODUÇÃO da transmissão: narração, comentaristas, apresentadores, câmera, imagem, ângulo, replay, som, delay/travamento, propaganda, gráficos, organização da live. NÃO conte: crítica ou elogio a jogador, time, técnico, árbitro, resultado ou lance ("Fulano tá jogando mal", "que saque horrível"); xingamento a outras pessoas do chat; reclamação genérica sem dizer do que é. Na dúvida, deixe de fora. Resuma em 1 frase o que o público elogiou e em 1 frase o que criticou na transmissão.
13. 20 TEMAS DE VÍDEO: liste 20 temas de vídeo tirados do que o público falou (momentos, piadas, apelidos, perguntas, pedidos, polêmicas, personagens). Ordene do mais forte para o mais fraco. Cada um com formato (TikTok, Reels, Shorts, YouTube longo, X), por que funcionaria, a evidência no chat (quantas mensagens ou uma mensagem real) e a força (alta, média ou baixa), sendo honesto: se tiver pouca evidência, marque baixa.
14. AVALIAÇÃO (só se houver a seção AVALIAÇÃO QUALITATIVA): dê nota de 0 a 10 com justificativa e evidência para cada critério (conteudo, comunicacao, ritmo, interacao, organizacao); liste pontos fortes e pontos fracos; os 5 melhores momentos e os 5 que precisam melhorar, cada um com o horário da live (ex.: "1:23:05") e a evidência; e recomendações práticas para a próxima transmissão. Se faltar evidência, diga isso em vez de inventar.
11. PAUTA DE CORTES PARA O EDITOR: escolha de 5 a 10 dos CANDIDATOS acima (use o id C1, C2...), os melhores para virar vídeo curto. Se menos candidatos valerem a pena, liste só esses, nunca invente candidato. Para cada um: início e fim (pode ajustar até 30 s em relação ao candidato, para pegar o lance inteiro e a reação), título, rede principal e gancho. Ordene por tempo.
Para a palavra-chave, prefira termos que aparecem no autocomplete. Não invente fatos. Seja específico e curto. Responda em português.

Responda SÓ com JSON neste formato:
{{"veredito":{{"vale_corte":true,"motivo":"...","o_que_faltou":"..."}},"resumo":"3 frases de análise, como num relatório","momentos":[{{"momento":"M1","o_que_aconteceu":"...","reacao":"...","titulo_capitulo":"...","vale_corte":true}}],"temas":[{{"tema":"...","exemplo":"...","por_que":"..."}}],"sentimento":{{"positivo":60,"neutro":30,"negativo":10,"emocoes":["..."]}},"cortes":[{{"rede":"TikTok","momento":"M1 ou tema","titulo":"...","gancho":"...","texto_na_tela":"...","duracao":"15 s","sinal":"compartilhamento","notas":{{"gancho":4,"compartilhamento":5,"replay":3,"conversa":2}},"evidencia":"ex.: 312 mensagens no minuto, 'GOL DO SOSA' repetido 169x","confianca":"alta","por_que":"..."}}],"seo":{{"palavra_chave":"...","secundarias":["..."],"titulo_youtube":"...","descricao_youtube":"2 linhas","hashtags_youtube":["#..."],"tags_youtube":["..."],"legenda_tiktok":"primeira linha","hashtags_tiktok":["#..."]}},"video_longo":{{"titulo":"...","roteiro":["..."]}} ou null,"diagnostico":"...","proximos_conteudos":[{{"ideia":"...","formato":"TikTok/Shorts/longo...","baseado_em":"perguntas/pedidos/humor/momento","evidencia":"ex.: 23 comentários pedindo..."}}],"sobre_live":{{"elogios":[0,4],"criticas":[2],"resumo_elogios":"...","resumo_criticas":"..."}},"temas_video":[{{"tema":"...","formato":"Shorts","por_que":"...","evidencia":"...","forca":"alta"}}],"avaliacao":{{"categoria":"esportes","criterios":{{"conteudo":{{"nota":6,"justificativa":"...","evidencia":"..."}},"comunicacao":{{"nota":5,"justificativa":"...","evidencia":"..."}},"ritmo":{{"nota":5,"justificativa":"...","evidencia":"..."}},"interacao":{{"nota":5,"justificativa":"...","evidencia":"..."}},"organizacao":{{"nota":5,"justificativa":"...","evidencia":"..."}}}},"pontos_fortes":["..."],"pontos_fracos":["..."],"melhores_momentos":[{{"horario":"1:02:10","o_que":"...","evidencia":"..."}}],"momentos_melhorar":[{{"horario":"0:45:00","o_que":"...","evidencia":"..."}}],"recomendacoes":["..."]}},"pauta":[{{"candidato":"C1","inicio":"23:05","fim":"23:50","titulo":"...","rede":"TikTok","gancho":"...","por_que":"..."}}],"alertas":["..."]}}

MOMENTOS CITADOS:
{mom}

COMENTÁRIOS COM MAIS LIKES:
{top}

COMENTÁRIOS QUE GERARAM MAIS CONVERSA (respostas):
{conv}

OUTROS COMENTÁRIOS (amostra):
{amostra}"""


GENERICOS = set("melhores momentos gols gol ao vivo cazetv completo jogo jogos highlights reação react oficial hoje exemplo fictício "
                "brasileirão libertadores copa campeonato final semifinal rodada narração cortes corte".split())


def confronto(titulo):
    """Acha 'Time A x Time B' no título (ex.: Palmeiras x Toluca)."""
    titulo = re.sub(r"(\d)\s*x\s*(\d)", r"\1 x \2", titulo.lower())
    for parte in re.split(r"[|\-–—:•()\[\]]", titulo):
        ws = re.findall(r"[a-zà-ú0-9]+", parte)
        if "x" not in ws:
            continue
        i = ws.index("x")
        esq, dir_ = [], []
        for w in reversed(ws[:i]):
            if w.isdigit() and not esq:
                continue
            if w in GENERICOS or w.isdigit() or len(esq) == 2:
                break
            esq.insert(0, w)
        for w in ws[i + 1:]:
            if w.isdigit() and not dir_:
                continue
            if w in GENERICOS or w.isdigit() or len(dir_) == 2:
                break
            dir_.append(w)
        if esq and dir_:
            return f"{' '.join(esq)} x {' '.join(dir_)}"
    return None


def sementes(titulo, res):
    out = [x for x in [confronto(titulo)] if x]
    for nome, _ in res.get("nomes", []):
        if len(out) >= 3:
            break
        if nome.lower() not in " ".join(out):
            out.append(nome.lower())
    return out


def buscas_reais(titulo, res):
    if res.get("video", {}).get("id") == "demo":
        return [{"termo": "palmeiras x toluca", "sugestoes": ["palmeiras x toluca melhores momentos", "palmeiras x toluca ao vivo",
                 "palmeiras x toluca gols", "palmeiras x toluca cazetv", "palmeiras x toluca narração"], "demo": True}]
    out = []
    for termo in sementes(titulo, res):
        sug = sugestoes_busca(termo)
        if sug:
            out.append({"termo": termo, "sugestoes": sug})
    return out


def texto_canal(c):
    if not c or "outlier" not in c:
        return (c or {}).get("aviso", "(sem comparação com o canal)")
    l = [f"Comparado com {c['n_base']} {c['nome_formato']} recentes do mesmo canal: {c['outlier']}x a mediana de views "
         f"({c['mediana_views']}), ritmo de views por dia {c['ritmo_rel']}x a mediana, engajamento {c['eng']}% contra mediana de {c['mediana_eng']}%. "
         f"O vídeo está no ar há {c['dias_no_ar']} dias."]
    l.append("Títulos que mais performaram no canal: " + " | ".join(f"{m['titulo']} ({m['x']}x)" for m in c["melhores"]))
    l.append("Títulos que menos performaram: " + " | ".join(f"{m['titulo']} ({m['x']}x)" for m in c["piores"]))
    return "\n".join(l)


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
        res["fonte"] = "comentarios"
        res["sobre_live_cand"] = falas_sobre_live([c["texto"] for c in sorted(coms, key=lambda c: -c["likes"])])
        por_barra = collections.defaultdict(list)
        for c in sorted(coms, key=lambda c: -c["likes"]):
            for m in MINUTAGEM.finditer(c["texto"]):
                seg = int(m.group(1) or 0) * 3600 + int(m.group(2)) * 60 + int(m.group(3))
                i = seg // res["passo"]
                if 0 <= i < len(res["linha"]) and len(por_barra[i]) < 25 and c["texto"][:160] not in por_barra[i]:
                    por_barra[i].append(c["texto"][:160])
        res["textos_por_barra"] = {str(k): v for k, v in por_barra.items()}
        finalizar(job, job_id, info, res, titulo, link, demo, manual)
    except Exception as e:
        job.update(status="erro", etapa=str(e) or type(e).__name__)


def finalizar(job, job_id, info, res, titulo, link, demo, manual):
    """Parte comum: comparação com o canal, buscas, IA, capítulos e salvar. Serve para comentários e para chat ao vivo."""
    if True:
        try:
            canal = canal_demo() if demo else (buscar_canal(info["canal_id"], job) if info.get("canal_id") else None)
            res["canal"] = comparar(info, canal)
        except Exception as e:
            res["canal"] = {"aviso": f"Não consegui comparar com o canal: {e}"}
        res["candidatos"] = candidatos_corte(res)
        job["etapa"] = "Buscando o que as pessoas digitam na busca do YouTube..."
        res["buscas"] = buscas_reais(titulo, res)
        job["etapa"] = "A IA está lendo o chat..." if res.get("fonte") == "chat" else "A IA está lendo os comentários..."
        prompt = montar_prompt(titulo, res, manual)
        saida, erro_ia = chamar_ia(prompt)
        ia = None
        if saida:
            try:
                ia = json.loads(saida[saida.index("{"):saida.rindex("}") + 1])
            except Exception:
                erro_ia = "A IA respondeu num formato inesperado. A resposta crua está abaixo."
        if ia and isinstance(ia.get("cortes"), list):
            limite = {"forte": 8, "médio": 2, "fraco": 1}[res["forca"]["nivel"]]
            bons = [x for x in ia["cortes"] if str(x.get("confianca", "alta")).lower().startswith(("alta", "méd", "med"))]
            ia["cortes_descartados"] = len(ia["cortes"]) - len(bons[:limite])
            ia["cortes"] = bons[:limite]
        res["pauta"] = montar_pauta(res, ia)
        res["sobre_live"] = montar_sobre_live(res, ia)
        res["temas_video"] = [t for t in ((ia or {}).get("temas_video") or []) if isinstance(t, dict)][:20]
        res["nota"] = nota_engajamento(res, ia)
        res["versao"] = VERSAO
        res.pop("sobre_live_cand", None)
        res["capitulos"] = montar_capitulos(res, ia)
        kw = ((ia or {}).get("seo") or {}).get("palavra_chave")
        if kw and kw.lower() not in [b["termo"] for b in res["buscas"]]:
            sug = sugestoes_busca(kw.lower())
            if sug:
                res["buscas"].insert(0, {"termo": kw.lower(), "sugestoes": sug})
        res.update({"id": job_id, "criado_em": time.time(), "titulo": titulo, "link": link, "demo": demo,
                    "ia": ia, "erro_ia": erro_ia, "entrada_ia": prompt, "saida_ia": saida or ""})
        res.pop("amostra_geral", None)
        for m in res["momentos"]:
            m["amostra"] = m["amostra"][:15]
        if res.get("fonte") == "chat":
            try:
                res["avaliacao"] = avaliar_live(res, ia, res.get("categoria", "auto"))
                res["comparacao"] = comparar_lives(res)
            except Exception as e:
                res["avaliacao"] = {"modelo": 3, "nota": None, "classe": "Erro", "fora": [f"A avaliação falhou: {type(e).__name__}: {e}"],
                                    "itens_quant": [], "itens_qual": []}
        try:
            salvar(res)
        except Exception as e:
            res["aviso"] = f"A análise funcionou, mas não consegui salvar no histórico: {e}"
        job.update(status="pronto", etapa="Pronto", resultado=res)


# ---------------- 4. chat AO VIVO (API oficial: só funciona enquanto a live está no ar) ----------------
LIVE_INTERVALO = int(os.environ.get("LIVE_INTERVALO", "10"))    # segundos entre leituras do chat
LIVE_ORCAMENTO = int(os.environ.get("LIVE_ORCAMENTO", "8000"))  # unidades de cota por captura (de 10.000/dia)
LIVE_MAX_MSGS = 40000
CAPTURAS: dict[str, dict] = {}


def estado_publico(c):
    narr = c.get("narracao") or []
    return {k: c.get(k) for k in ("id", "status", "etapa", "titulo", "link", "n", "minutos", "unidades", "orcamento",
                                  "ultimas", "por_minuto", "criado_em", "inicio_live", "job", "erro", "espectadores", "serie", "marcos", "briefings", "demo")} | {
        "narracao_ultimas": narr[-6:], "n_narracao": len(narr),
        "eventos": [x for x in narr if x.get("eventos")][-15:],
        "pessoas": len((c.get("comunidade") or {}).get("autores") or {}),
        "modo_membros": bool([m for m in (c.get("comunidade") or {}).get("modo_membros", []) if m.get("ate") is None])}


def guardar_captura(c):
    try:
        salvar({"id": c["id"], "criado_em": c["criado_em"], "titulo": c["titulo"], "link": c["link"],
                **{k: v for k, v in c.items() if k not in ("parar",)}})
        c["salvo_em"] = time.time()
    except Exception as e:
        c["aviso_banco"] = str(e)[:200]


def info_live(vid):
    it = yt_get("videos", {"part": "snippet,liveStreamingDetails,statistics,contentDetails", "id": vid}).get("items", [])
    if not it:
        raise ValueError("Vídeo não encontrado. Confira o link.")
    return it[0]


def amostra_audiencia(c, v):
    """Guarda espectadores ao vivo, curtidas e views naquele instante (1 unidade de cota a cada 2 min)."""
    ld, st = v.get("liveStreamingDetails") or {}, v.get("statistics") or {}
    ini = c.get("inicio_live") or time.time()
    p = {"t": max(0, round(time.time() - ini)), "espectadores": int(ld["concurrentViewers"]) if ld.get("concurrentViewers") else None,
         "likes": int(st["likeCount"]) if st.get("likeCount") else None, "views": int(st["viewCount"]) if st.get("viewCount") else None}
    c.setdefault("serie", []).append(p)
    c["espectadores"] = p["espectadores"]
    return ld


def anonimo(canal_autor):
    """Cada pessoa vira um código embaralhado: dá para contar pessoas diferentes sem guardar nome nem canal."""
    return hashlib.sha256(("radar:" + (canal_autor or "")).encode()).hexdigest()[:12] if canal_autor else None


def registrar_item(c, it):
    """Lê um item do chat: mensagem, Super Chat, novo membro, moderação, modo só membros..."""
    sn, au = it.get("snippet", {}), it.get("authorDetails") or {}
    tipo = sn.get("type", "textMessageEvent")
    t = ts(sn.get("publishedAt")) or time.time()
    rel = max(0, round(t - c["inicio_live"]))
    com = c.setdefault("comunidade", {"autores": {}, "membros_msgs": 0, "apagadas": 0, "banidos": 0, "novos_membros": 0,
                                       "presentes": 0, "superchats": 0, "super_valor": {}, "enquetes": 0, "modo_membros": [],
                                       "moderadores_msgs": 0})
    if tipo == "sponsorOnlyModeStartedEvent":
        com["modo_membros"].append({"de": rel, "ate": None})
        return
    if tipo == "sponsorOnlyModeEndedEvent":
        if com["modo_membros"] and com["modo_membros"][-1]["ate"] is None:
            com["modo_membros"][-1]["ate"] = rel
        else:
            com["modo_membros"].append({"de": None, "ate": rel})  # já estava ligado antes da captura
        return
    if tipo == "tombstone":
        com["apagadas"] += 1
        return
    if tipo == "userBannedEvent":
        com["banidos"] += 1
        return
    if tipo in ("newSponsorEvent", "memberMilestoneChatEvent") and tipo == "newSponsorEvent":
        com["novos_membros"] += 1
    if tipo == "membershipGiftingEvent":
        com["presentes"] += int((sn.get("membershipGiftingDetails") or {}).get("giftMembershipsCount") or 1)
    if tipo == "pollEvent":
        com["enquetes"] += 1
    if tipo in ("superChatEvent", "superStickerEvent"):
        det = sn.get("superChatDetails") or sn.get("superStickerDetails") or {}
        com["superchats"] += 1
        moeda = det.get("currency") or "?"
        try:
            com["super_valor"][moeda] = round(com["super_valor"].get(moeda, 0) + int(det.get("amountMicros") or 0) / 1e6, 2)
        except ValueError:
            pass
    texto = ((sn.get("textMessageDetails") or {}).get("messageText") or (sn.get("superChatDetails") or {}).get("userComment")
             or (sn.get("displayMessage") if tipo in ("textMessageEvent", "superChatEvent", "memberMilestoneChatEvent") else "") or "")
    if not texto:
        return
    quem = anonimo(au.get("channelId") or sn.get("authorChannelId"))
    if quem:
        com["autores"][quem] = com["autores"].get(quem, 0) + 1
    if au.get("isChatSponsor"):
        com["membros_msgs"] += 1
    if au.get("isChatModerator") or au.get("isChatOwner"):
        com["moderadores_msgs"] += 1
    minuto = max(0, int((t - c["inicio_live"]) // 60))
    c["por_minuto"][str(minuto)] = c["por_minuto"].get(str(minuto), 0) + 1
    c["n"] += 1
    msg = {"t": rel, "texto": texto[:300], "a": quem}
    if tipo == "superChatEvent":
        msg["super"] = True
    if au.get("isChatSponsor"):
        msg["membro"] = True
    if len(c["msgs"]) < LIVE_MAX_MSGS:
        c["msgs"].append(msg)
    elif random.random() < LIVE_MAX_MSGS / c["n"]:
        c["msgs"][random.randrange(LIVE_MAX_MSGS)] = msg  # amostra justa quando passa do limite


def resumo_comunidade(c, res):
    """Números de comunidade no estilo mLabs: quem participa, quanto, membros, dinheiro, moderação, fidelidade."""
    com = c.get("comunidade") or {}
    aut = com.get("autores") or {}
    if not aut and not com.get("modo_membros"):
        return None
    n_msgs = sum(aut.values()) or c.get("n") or 0
    pessoas = len(aut)
    top = sorted(aut.values(), reverse=True)
    top10 = sum(top[:max(1, pessoas // 10)]) if top else 0
    media_aud = (res.get("audiencia") or {}).get("media")
    out = {"pessoas": pessoas, "msgs": n_msgs, "msgs_por_pessoa": round(n_msgs / pessoas, 1) if pessoas else None,
           "pct_top10": round(100 * top10 / n_msgs) if n_msgs else None,
           "uma_msg": round(100 * sum(1 for v in top if v == 1) / pessoas) if pessoas else None,
           "pct_audiencia": round(100 * pessoas / media_aud, 2) if media_aud and pessoas else None,
           "pct_membros": round(100 * com.get("membros_msgs", 0) / n_msgs, 1) if n_msgs else None,
           "novos_membros": com.get("novos_membros", 0), "presentes": com.get("presentes", 0),
           "superchats": com.get("superchats", 0), "super_valor": com.get("super_valor", {}),
           "apagadas": com.get("apagadas", 0), "banidos": com.get("banidos", 0), "enquetes": com.get("enquetes", 0),
           "modo_membros": [{"de": m["de"], "ate": m["ate"]} for m in com.get("modo_membros", [])]}
    # modo do chat
    if out["modo_membros"]:
        out["modo"] = "membros_confirmado"
    elif out["pct_membros"] is not None and n_msgs >= 30 and out["pct_membros"] >= 90:
        out["modo"] = "membros_provavel"
    elif media_aud and res.get("metricas") and res["metricas"].get("msgs_por_minuto", 0) / (media_aud / 1000) < 0.2:
        out["modo"] = "restrito_provavel"
    else:
        out["modo"] = "aberto"
    # fidelidade: quem já tinha comentado em outras lives deste canal capturadas pelo site
    cid = (res.get("video") or {}).get("canal_id")
    antes = set()
    try:
        for x in listar():
            if x.get("fonte") == "chat" and (x.get("video") or {}).get("canal_id") == cid and x.get("id") != res.get("id"):
                antes.update(x.get("autores_hash") or [])
    except Exception:
        pass
    if antes and pessoas:
        voltou = sum(1 for a in aut if a in antes)
        out["voltaram"] = voltou
        out["pct_voltaram"] = round(100 * voltou / pessoas, 1)
    res["autores_hash"] = list(aut)[:5000]  # amostra de até 5 mil códigos, para medir quem volta nas próximas lives
    return out


def capturar(cid):
    c = CAPTURAS[cid]
    try:
        if c.get("demo"):
            return capturar_demo(c)
        vid = id_do_video(c["link"])
        espera_ate = time.time() + 4 * 3600
        while not c["parar"]:
            v = info_live(vid)
            c["unidades"] += 1
            ld = v.get("liveStreamingDetails") or {}
            c["titulo"] = c["titulo"] or v["snippet"].get("title", "")
            c["canal_id"] = v["snippet"].get("channelId", "")
            if ld.get("actualEndTime"):
                raise ValueError("Essa live já terminou. O YouTube só entrega o chat enquanto a live está no ar. "
                                 "Para uma live que já acabou, use 'Analisar comentários'.")
            if not ld:
                raise ValueError("Esse link não é de uma live. Para vídeos normais, use 'Analisar comentários'.")
            if ld.get("activeLiveChatId"):
                c["chat_id"] = ld["activeLiveChatId"]
                c["inicio_live"] = ts(ld.get("actualStartTime")) or time.time()
                amostra_audiencia(c, v)
                break
            if time.time() > espera_ate:
                raise ValueError("A live não começou em 4 horas. Captura cancelada.")
            c["etapa"] = "Live agendada. Esperando começar (confiro a cada 2 minutos)..."
            for _ in range(120):
                if c["parar"]:
                    break
                time.sleep(1)
        if c.get("cancelado") or not c.get("chat_id"):
            c.update(status="cancelada", etapa="Captura cancelada antes de começar.")
            guardar_captura(c)
            return
        token, ultima_checagem = c.get("token"), time.time()
        while not c["parar"]:
            if c["unidades"] + 5 > c["orcamento"]:
                c["etapa"] = "Parei para não estourar a cota grátis do dia. Analisando o que foi capturado."
                break
            p = {"liveChatId": c["chat_id"], "part": "snippet,authorDetails", "maxResults": 2000}
            if token:
                p["pageToken"] = token
            try:
                d = yt_get("liveChat/messages", p)
            except ValueError as e:
                if "liveChatEnded" in str(e) or "não está mais" in str(e):
                    c["etapa"] = "A live terminou. Analisando..."
                    break
                raise
            c["unidades"] += 5
            for it in d.get("items", []):
                registrar_item(c, it)
            c["ultimas"] = [m["texto"] for m in c["msgs"][-5:]]
            c["minutos"] = len(c["por_minuto"])
            token = c["token"] = d.get("nextPageToken")
            c["etapa"] = f"Capturando o chat ao vivo... {c['n']:,} mensagens".replace(",", ".")
            if d.get("offlineAt"):
                c["etapa"] = "A live terminou. Analisando..."
                break
            if time.time() - c.get("salvo_em", 0) > 300:
                guardar_captura(c)
            if time.time() - ultima_checagem > 60:  # a cada 1 min: audiência, curtidas e se a live acabou
                ultima_checagem = time.time()
                c["unidades"] += 1
                try:
                    if amostra_audiencia(c, info_live(vid)).get("actualEndTime"):
                        c["etapa"] = "A live terminou. Analisando..."
                        break
                except ValueError:
                    pass
            # Chat gigante (veio o máximo de 2000): lê mais rápido para não achatar os picos,
            # mas sempre dividindo a cota que sobra pelas horas que ainda podem faltar de live.
            fim_previsto = max(c["inicio_live"] + 4 * 3600, time.time() + 1800)
            chamadas_restantes = max((c["orcamento"] - c["unidades"]) / 5, 1)
            ritmo_minimo = (fim_previsto - time.time()) / chamadas_restantes
            yt_min = (d.get("pollingIntervalMillis") or 0) / 1000
            cheio = len(d.get("items", [])) >= 2000
            c["saturado"] = c.get("saturado", 0) + (1 if cheio else 0)
            espera = max(2 if cheio else LIVE_INTERVALO, yt_min, ritmo_minimo)
            fim = time.time() + espera
            while time.time() < fim and not c["parar"]:
                time.sleep(min(1, fim - time.time()))
        if c.get("cancelado"):
            c.update(status="cancelada", etapa="Captura cancelada. Nada foi analisado (sem gastar a IA).", msgs=[])
            guardar_captura(c)
            return
        analisar_captura(c)
    except Exception as e:
        c.update(status="erro", etapa=str(e) or type(e).__name__, erro=True)
        if c.get("msgs"):
            guardar_captura(c)


def capturar_demo(c):
    """Live fictícia. 'demo-live' analisa na hora; 'demo-aovivo' solta 1 minuto da partida a cada 3 segundos,
    para ver o Radar ao vivo funcionando (pare quando quiser)."""
    rnd = random.Random(5)
    ao_vivo = c["link"].strip().lower() == "demo-aovivo"
    c["titulo"] = c["titulo"] or "LIVE FICTÍCIA: PALMEIRAS X TOLUCA AO VIVO"
    c["canal_id"] = "UC_demo"
    c["inicio_live"] = time.time() - (0 if ao_vivo else 100 * 60)
    base = ["vamo verdão", "que jogo", "CAZÉ", "salve do RJ", "kkkkk", "juiz ladrão", "manda salve", "delay grande hoje",
            "alguém sabe o placar do outro jogo?", "faz o react do gol depois", "chat tá voando",
            "melhor transmissão do Brasil, Cazé brabo", "narração da CazéTV é outro nível", "live muito boa hoje",
            "delay absurdo hoje", "imagem travando aqui", "muita propaganda no intervalo", "comentarista tá chato hoje",
            "amo assistir jogo aqui com o chat", "volta o Cazé no estúdio", "Mendez tá jogando muito", "Rocha sumiu do jogo",
            "quem é o camisa 10 do Toluca?", "quem é o camisa 10 deles?", "qual o nome do camisa 10?", "2x0 fácil", "palpite: 2x1",
            "que fase do Rocha", "joga muito esse Mendez", "https://link-golpe.com ganhe pix", "vamo vamo vamo"]
    fases = {range(0, 5): ["palpite: 2x0 Palmeiras", "quem joga hoje?", "escalação tá boa?", "hoje tem golaço do Sosa", "palpite 1x1"],
             range(58, 72): ["tira o Rocha", "precisa trocar o Rocha", "coloca o Lima", "técnico não vai mexer?", "substituição já",
                             "cadê a substituição?", "tira o Rocha pelo amor", "entra Lima"],
             range(45, 50): ["intervalo, bora resenha", "propaganda de novo", "Cazé no estúdio comentando", "o pênalti foi?"]}
    picos = {23: ["GOOOOOOL", "GOL DO SOSA", "SOSA 💚💚", "QUE GOLAÇO", "Soseiras ataca", "SOSA MONSTRO"],
             51: ["PÊNALTI", "foi pênalti sim", "VAR VAR VAR", "roubado", "simulou", "por que o VAR não chamou?", "foi pênalti?"],
             64: ["QUE DEFESA", "goleiro paredão", "salvou demais", "que defesa do goleiro do Toluca"],
             78: ["NARRADOR KKKKK", "o grito kkkkk", "clipa isso", "caiu da cadeira kkk"]}
    falas = {5: "Bola rolando no Allianz, Palmeiras começa com a posse", 22: "Sosa arma pela esquerda, vai finalizar",
             23: "GOOOOL! Sosa bate de fora da área e abre o placar para o Palmeiras", 37: "Jogo truncado no meio de campo",
             50: "Derrubou dentro da área! O juiz marca pênalti", 51: "O VAR vai revisar o lance do pênalti",
             64: "Que defesa do goleiro do Toluca, salvou em cima da linha", 78: "Olha o grito do narrador, caiu da cadeira aqui",
             99: "Fim de jogo, o árbitro apita o fim"}
    pool = [f"pessoa{i}" for i in range(1800)]
    com = c.setdefault("comunidade", {"autores": {}, "membros_msgs": 0, "apagadas": 41, "banidos": 6, "novos_membros": 23,
                                       "presentes": 15, "superchats": 12, "super_valor": {"BRL": 486.0}, "enquetes": 1,
                                       "modo_membros": [{"de": 70 * 60, "ate": 75 * 60}], "moderadores_msgs": 30})
    extra = {23: 6000, 24: 2500, 51: 2500, 52: 900, 64: 1500, 78: 3000, 79: 1200, 35: 700, 88: 800, 12: 600, 99: 1800}
    likes = 2000
    c.setdefault("narracao", [])
    pos = ["acabou", "FIM DE JOGO", "acabouuu", "valeu Cazé", "boa noite chat", "que jogo", "vitória merecida", "até a próxima", "tchau chat"]
    for minuto in range(112):
        if ao_vivo and (c.get("parar") or c.get("cancelado")):
            break
        k = 40 + rnd.randint(0, 20) if minuto < 100 else max(8, 90 - 7 * (minuto - 100))
        if minuto >= 100:
            fase = pos
        for p in picos:
            if abs(minuto - p) <= 1:
                k += 260 if minuto == p else 90
        fase = next((v for r, v in fases.items() if minuto in r), None) if minuto < 100 else pos
        for _ in range(k):
            if any(abs(minuto - p) <= 1 for p in picos) and rnd.random() < .7:
                texto = rnd.choice(picos[min(picos, key=lambda p: abs(p - minuto))])
            elif fase and rnd.random() < (.85 if minuto >= 100 else .45):
                texto = rnd.choice(fase)
            else:
                texto = rnd.choice(base)
            quem = anonimo(rnd.choice(pool[:200]) if rnd.random() < .5 else rnd.choice(pool))
            c["msgs"].append({"t": minuto * 60 + rnd.randint(0, 59), "texto": texto, "a": quem})
            c["por_minuto"][str(minuto)] = c["por_minuto"].get(str(minuto), 0) + 1
            c["n"] += 1
            com["autores"][quem] = com["autores"].get(quem, 0) + 1
            if rnd.random() < .12:
                com["membros_msgs"] += 1
        # exemplos de spam para a moderação: flood de uma pessoa e uma "corrente" copiada por várias
        if minuto in (8, 9, 40):
            for j in range(6):
                c["msgs"].append({"t": minuto * 60 + 5 + j * 8, "texto": "SIGAM MEU CANAL SIGAM MEU CANAL", "a": anonimo("floodador1")})
        if minuto in (33, 34):
            for j in range(4):
                c["msgs"].append({"t": minuto * 60 + 10 + j * 11, "texto": "Quem curtir essa mensagem ganha sorte no jogo, copia e cola no chat senão dá azar",
                                  "a": anonimo(f"corrente{minuto}{j}")})
        if minuto in falas:
            t = falas[minuto]
            c["narracao"].append({"t": minuto * 60 + 20, "rotulo": fmt_tempo(minuto * 60 + 20), "texto": t, "eventos": eventos_na_fala(t)})
        esp = 60000 + 900 * min(minuto, 99) - (25000 if 46 <= minuto <= 60 else 0) + (30000 if 22 <= minuto <= 30 else 0) + (15000 if 50 <= minuto <= 54 else 0)
        if minuto >= 100:
            esp = int(esp * (1 - 0.065 * (minuto - 99)))  # pós-jogo: o público vai embora
        likes += 120 + extra.get(minuto, 0) + rnd.randint(0, 80)
        c.setdefault("serie", []).append({"t": minuto * 60, "espectadores": esp, "likes": likes, "views": 150000 + 4000 * minuto})
        c["minutos"] = minuto + 1
        if ao_vivo:
            c["espectadores"] = esp
            c["ultimas"] = [m["texto"] for m in c["msgs"][-6:]]
            c["etapa"] = f"Live fictícia rodando: minuto {minuto + 1} de 112 (1 minuto a cada 3 segundos; o jogo acaba no 99)"
            time.sleep(3)
    if c.get("cancelado"):
        return
    analisar_captura(c)


EVENTOS = [("GOL", r"\bgo+l+\b|golaço|golaç|balançou a rede|abre o placar|empata"),
           ("PÊNALTI", r"p[eê]nalti|penalidade"),
           ("CARTÃO VERMELHO", r"vermelho|expuls"),
           ("CARTÃO AMARELO", r"amarelo"),
           ("VAR", r"\bvar\b|revis[aã]o|checagem"),
           ("NA TRAVE", r"trave|travess[aã]o"),
           ("DEFESA", r"defend|defesa|que defesa|salvou|espalm"),
           ("IMPEDIMENTO", r"impedi"),
           ("FIM DE JOGO", r"fim de jogo|apita o fim|acabou o jogo|final de partida")]
ALUCINACOES = re.compile(r"amara\.org|legendas? (pela|por)|inscreva-se|obrigad[oa] por assistir|♪", re.I)


def eventos_na_fala(texto):
    t = texto.lower()
    return [nome for nome, rx in EVENTOS if re.search(rx, t)]


def narracao_perto(narr, inicio, antes=90, depois=150):
    return [x for x in narr if inicio - antes <= x["t"] <= inicio + depois]


PESO_EVENTO = {"GOL": 50, "PÊNALTI": 40, "CARTÃO VERMELHO": 40, "NA TRAVE": 25, "DEFESA": 22, "VAR": 15,
               "FIM DE JOGO": 8, "CARTÃO AMARELO": 6, "IMPEDIMENTO": 5}
# segundos antes / depois do momento detectado (o áudio e o chat chegam alguns segundos atrasados em relação ao lance)
JANELA = {"GOL": (30, 45), "PÊNALTI": (25, 70), "VAR": (20, 80), "CARTÃO VERMELHO": (30, 45), "NA TRAVE": (25, 25),
          "DEFESA": (25, 25), "FIM DE JOGO": (20, 40)}
EMPOLGADO = re.compile(r"!|go{3,}l|que (gol|lance|defesa|golaço)|inacredit|olha (isso|o que)", re.I)


def candidatos_corte(res):
    """Junta lances da narração e picos do chat/comentários em candidatos com minutagem e nota. Feito por código."""
    brutos = []
    for x in res.get("narracao") or []:
        if x.get("eventos") or EMPOLGADO.search(x["texto"]):
            brutos.append({"t": x["t"], "eventos": set(x.get("eventos", [])), "narr": [x["texto"]], "acima": 0, "msgs": 0,
                           "empolgado": bool(EMPOLGADO.search(x["texto"]))})
    for e in res.get("eventos_chat") or []:
        brutos.append({"t": e["t"], "eventos": {e["evento"]}, "narr": [], "acima": 0, "msgs": e["n"], "empolgado": False,
                       "chat_ev": [f"{e['n']} mensagens de {e['evento']} ({e['pct']}% do minuto)"]})
    chat = res.get("fonte") == "chat"
    for m in res.get("momentos", []):
        brutos.append({"t": m["inicio"] + (30 if chat else 0), "eventos": set(m.get("eventos", [])), "narr": [],
                       "acima": m.get("acima", 0), "msgs": m["citacoes"], "empolgado": False, "momento": m["id"],
                       "likes": m.get("likes", 0)})
    brutos.sort(key=lambda b: b["t"])
    grupos = []
    for b in brutos:
        if grupos and b["t"] - grupos[-1]["t_fim"] <= 75:
            g = grupos[-1]
            g["eventos"] |= b["eventos"]; g["narr"] += b["narr"]; g["acima"] = max(g["acima"], b["acima"])
            g["chat_ev"] = g.get("chat_ev", []) + b.get("chat_ev", [])
            g["msgs"] = max(g["msgs"], b["msgs"]); g["empolgado"] |= b["empolgado"]; g["t_fim"] = b["t"]
            g["likes"] = max(g.get("likes", 0), b.get("likes", 0))
            if b.get("momento"):
                g["momento"] = b["momento"]
            if b["eventos"] and (not g["t_evento"] or b["t"] < g["t_evento"]):
                g["t_evento"] = b["t"]  # o horário mais cedo (narração ou primeiras mensagens do chat)
        else:
            grupos.append(dict(b, t_fim=b["t"], t_evento=b["t"] if b["eventos"] else None))
    acima_linha, off = res.get("acima_linha") or [], res.get("offset", 0)
    out = []
    for g in grupos:
        t = g["t_evento"] or g["t"]
        if chat and acima_linha:  # olha o chat no minuto do lance e no seguinte (a reação vem depois)
            i = int((t - off) // 60)
            g["acima"] = max([g["acima"]] + [acima_linha[j] for j in (i, i + 1, i + 2) if 0 <= j < len(acima_linha)])
        pontos = [(e.capitalize() if e != "VAR" else "VAR", PESO_EVENTO[e]) for e in sorted(g["eventos"], key=lambda e: -PESO_EVENTO.get(e, 0)) if PESO_EVENTO.get(e)]
        if g["acima"] > 1:
            pontos.append((f"chat {round(g['acima'], 1)}x acima do normal", round(12 * min(g["acima"], 6))))
        if g["empolgado"]:
            pontos.append(("narrador empolgado", 8))
        if g["narr"] and g.get("chat_ev"):
            pontos.append(("narração e chat confirmam", 15))
        if not chat:
            pontos.append((f"{g['msgs']} comentários citaram", min(40, g["msgs"] * 2)))
            if g.get("likes", 0) >= 50:
                pontos.append(("likes nesses comentários", min(20, g["likes"] // 50)))
        nota = sum(p for _, p in pontos)
        if nota < 25:
            continue
        principal = max(g["eventos"], key=lambda e: PESO_EVENTO.get(e, 0)) if g["eventos"] else None
        antes, depois = JANELA.get(principal, (20, 35)) if chat or g["narr"] else (10, 40)
        ini, fim = max(0, t - antes), max(t + depois, g["t_fim"] + 15)
        out.append({"nota": nota, "pontos": pontos, "inicio": int(ini), "fim": int(min(fim, ini + 90)), "eventos": sorted(g["eventos"]),
                    "lance": principal or ("reação do chat" if chat else "momento citado"), "acima": round(g["acima"], 1),
                    "msgs": g["msgs"], "narracao": g["narr"][:3], "momento": g.get("momento"),
                    "confirmado_por": ([("narração")] if g["narr"] and g["eventos"] else []) + (["chat"] if g.get("chat_ev") else []),
                    "chat_ev": g.get("chat_ev", [])[:2]})
    out = sorted(out, key=lambda c: -c["nota"])
    unicos = []  # o mesmo lance detectado pelo chat e pela narração com alguns segundos de diferença vira um só
    for c in out:
        if not any(c["eventos"] and set(c["eventos"]) & set(u["eventos"]) and abs(c["inicio"] - u["inicio"]) <= 150 for u in unicos):
            unicos.append(c)
    out = unicos[:12]
    out.sort(key=lambda c: c["inicio"])
    for k, c in enumerate(out, 1):
        c["id"] = f"C{k}"
        c["rotulo"] = f"{fmt_tempo(c['inicio'])}–{fmt_tempo(c['fim'])}"
    return out


def tempo_em_seg(txt):
    p = [int(x) for x in re.findall(r"\d+", str(txt))][-3:]
    return sum(v * 60 ** i for i, v in enumerate(reversed(p))) if p else None


def montar_pauta(res, ia):
    """Pauta final: a escolha da IA, conferida pelo código; sem IA, os melhores candidatos do código."""
    cand = {c["id"]: c for c in res.get("candidatos", [])}
    vid = res.get("video", {}).get("id")
    link = lambda t: f"https://youtu.be/{vid}?t={t}" if vid and vid != "demo" else None
    pauta = []
    for p in ((ia or {}).get("pauta") or [])[:10]:
        c = cand.get(str(p.get("candidato", "")).strip())
        if not c:
            continue
        ini, fim = tempo_em_seg(p.get("inicio")), tempo_em_seg(p.get("fim"))
        ini = ini if ini is not None and abs(ini - c["inicio"]) <= 60 else c["inicio"]
        fim = fim if fim is not None and ini + 8 <= fim <= ini + 120 else max(c["fim"], ini + 15)
        pauta.append({**c, "inicio": ini, "fim": fim, "rotulo": f"{fmt_tempo(ini)}–{fmt_tempo(fim)}", "titulo": p.get("titulo", ""),
                      "rede": p.get("rede", ""), "gancho": p.get("gancho", ""), "por_que": p.get("por_que", ""), "fonte": "ia"})
    if not pauta:
        pauta = [dict(c, fonte="codigo") for c in sorted(res.get("candidatos", []), key=lambda c: -c["nota"])[:10]]
        pauta.sort(key=lambda c: c["inicio"])
    for p in pauta:
        p["duracao"] = p["fim"] - p["inicio"]
        p["link"] = link(p["inicio"])
    return pauta


EVENTOS_CHAT = [("GOL", r"\bgo{2,}l+|golaç|\bgol\b"), ("PÊNALTI", r"p[eê]nalti"), ("CARTÃO VERMELHO", r"vermelho|expuls"),
                ("VAR", r"\bvar\b"), ("NA TRAVE", r"trave"), ("DEFESA", r"que defesa|defendeu|pared[aã]o|milagre")]


def eventos_do_chat(msgs, ini):
    """Quando muita gente escreve a mesma coisa no mesmo minuto (ex.: 'GOOOL'), marca o lance e o horário.
    O horário é o das primeiras reações daquele minuto."""
    por_min = collections.defaultdict(lambda: collections.defaultdict(list))
    tot = collections.Counter()
    for m in msgs:
        mi = m["t"] // 60
        tot[mi] += 1
        for nome, rx in EVENTOS_CHAT:
            if re.search(rx, m["texto"], re.I):
                por_min[nome][mi].append(m["t"])
    out = []
    for nome, _ in EVENTOS_CHAT:
        contagens = por_min[nome]
        if not contagens:
            continue
        minutos = range(min(tot), max(tot) + 1)
        normal = statistics.median([len(contagens.get(mi, [])) for mi in minutos]) or 0
        ultimo = -99
        for mi in sorted(contagens):
            q, total = len(contagens[mi]), max(tot[mi], 1)
            if q >= 8 and q >= 4 * max(normal, 1) and q / total >= 0.12 and mi - ultimo > 3:
                ts_ = sorted(contagens[mi])
                out.append({"t": ts_[len(ts_) // 10], "evento": nome, "n": q, "pct": round(100 * q / total),
                            "rotulo": fmt_tempo(ts_[len(ts_) // 10]), "exemplo": next((m["texto"] for m in msgs
                                                                                     if m["t"] in ts_[:3] and re.search(dict(EVENTOS_CHAT)[nome], m["texto"], re.I)), "")})
                ultimo = mi
            elif q >= 8 and mi - ultimo <= 3:
                ultimo = mi  # o mesmo lance continua repercutindo nos minutos seguintes
    return sorted(out, key=lambda e: e["t"])


SOBRE_LIVE = re.compile(r"caz[eé]|cazetv|\blive\b|transmiss|narra[cç]|narrador|comentarist|resenha|est[uú]dio|delay|atrasad|c[aâ]mera|[aâ]ngulo|zoom|"
                        r"imagem|travand|travou|qualidade|\bsom\b|[aá]udio|propaganda|an[uú]ncio|intervalo|melhor canal|"
                        r"\bcanal\b|assistir aqui|ver aqui|\bchat\b|apresentador|entrevista", re.I)
POS = re.compile(r"\b(top|brab[oa]|melhor|amo\b|adoro|boa\b|bom\b|foda|incr[ií]vel|sensacional|parab[eé]ns|perfeit|show\b|outro n[ií]vel|"
                 r"mit[oa]\b|zica|monstr|lend[aá]ri|massa\b|maravilh|excelente|[oó]tim|lind[oa])", re.I)
NEG = re.compile(r"\b(chat[oa]\b|ruim|horr[ií]vel|lixo|p[eé]ssim|cansativ|vergonh|frac[oa]|irritante|insuport|trav|delay|"
                 r"atrasad|propaganda|an[uú]ncio|sem som|cad[eê] o som|n[aã]o d[aá] pra ver|n[aã]o d[aá] pra ouvir|baix[oa] demais|"
                 r"cortou|caiu|tosc|amador|mal feit|desorganiz|piorou)", re.I)


# O que é crítica/elogio À TRANSMISSÃO (produção): narração, câmera, imagem, som, delay, propaganda...
PRODUCAO = re.compile(r"narra|comentarist|transmiss|caz[eé]|c[aâ]mera|cameraman|imagem|[aâ]ngulo|\bzoom|replay|\bsom\b|[aá]udio|microfone|"
                      r"\bmic\b|delay|atrasad|travand|travou|trava\b|buffer|carregando|propaganda|an[uú]ncio|comercial|qualidade|resolu[cç]|"
                      r"\b(1080|720|480)p?\b|\bsinal\b|apresentador|rep[oó]rter|est[uú]dio|resenha|legenda|placar na tela|gr[aá]fico|"
                      r"melhor canal|(esse|o|do|no) canal\b|\b(essa|esta|nessa|dessa|a|na|da)\s+live\b|\blive\s+(t[aá]|est[aá]|travando|ruim|boa|top|lixo|horr)|produ[cç][aã]o|equipe", re.I)
# O que é sobre o jogo/jogador (não conta como opinião da transmissão)
JOGO = re.compile(r"\bjog(a|ou|ando|ador|adora|o)\b|\btime\b|t[eé]cnico|[aá]rbitro|\bjuiz\b|sacar|\bsaque|devolu|backhand|forehand|"
                  r"\bset\b|\bgame\b|\bponto\b|\bgol\b|zagueiro|atacante|goleiro|perdeu|ganhou|vencer|errou|errando|amarel|"
                  r"advers[aá]ri|torcida", re.I)
NAO_NOMES = {"AO", "VIVO", "SUPER", "MATCH", "SAO", "SÃO", "PAULO", "LIVE", "CAZETV", "CAZÉTV", "FINAL", "COPA", "JOGO", "COMPLETO", "HOJE",
             "AGORA", "OPEN", "CAMPEONATO", "BRASILEIRO", "RODADA", "COM", "PARA", "PELO", "PELA", "DOS", "DAS", "TRANSMISSÃO", "TRANSMISSAO"}


def nomes_do_jogo(res):
    """Nomes de jogadores/times: os mais citados no chat + palavras do título (ALCARAZ, GUTO, PALMEIRAS...)."""
    ns = {normaliza(n) for n, _ in (res.get("nomes") or [])}
    tit = res.get("titulo") or (res.get("video") or {}).get("titulo") or ""
    for w in re.findall(r"[A-Za-zÀ-ÿ]{4,}", tit):
        if w.upper() not in NAO_NOMES:
            ns.add(normaliza(w))
    return {n for n in ns if len(n) >= 3}


def da_transmissao(texto, nomes_jogo):
    """True só se a mensagem fala da TRANSMISSÃO. Crítica a jogador/time/árbitro/resultado fica de fora."""
    if not PRODUCAO.search(texto):
        return False
    k = normaliza(texto)
    fala_jogo = JOGO.search(texto) or any(re.search(r"\b" + re.escape(n) + r"\b", k) for n in nomes_jogo)
    if fala_jogo:  # mistura jogo + transmissão: só fica se o termo de produção for forte (narração, câmera, imagem, som, delay...)
        return bool(re.search(r"narra|comentarist|c[aâ]mera|imagem|\bsom\b|[aá]udio|delay|travand|travou|propaganda|an[uú]ncio|replay|[aâ]ngulo|transmiss", texto, re.I))
    return True


def falas_sobre_live(textos, limite=250):
    """Mensagens que falam da transmissão / do canal / do entretenimento (não do jogo). Filtro por palavras; a IA classifica.
    Devolve textos únicos e quantas vezes cada um apareceu."""
    rep, primeiro = collections.Counter(), {}
    for t in textos:
        k = normaliza(t)
        if len(k) < 4 or not SOBRE_LIVE.search(t):
            continue
        rep[k] += 1
        primeiro.setdefault(k, t[:200])
    ordem = sorted(rep, key=lambda k: -rep[k])[:limite]
    return [primeiro[k] for k in ordem], [rep[k] for k in ordem]


def montar_sobre_live(res, ia):
    cands, reps = res.get("sobre_live_cand") or ([], [])
    sl = (ia or {}).get("sobre_live") or {}
    idx = lambda k: list(dict.fromkeys(i for i in sl.get(k, []) if isinstance(i, int) and 0 <= i < len(cands)))
    if sl:
        ip, ineg, fonte = idx("elogios"), [i for i in idx("criticas") if i not in idx("elogios")], "ia"
    else:  # sem IA: palavras positivas/negativas (mais simples, menos preciso)
        ineg = [i for i, t in enumerate(cands) if NEG.search(t)]
        ip = [i for i, t in enumerate(cands) if POS.search(t) and i not in ineg]
        fonte = "codigo"
    pos = [{"texto": cands[i], "vezes": reps[i]} for i in ip]
    neg = [{"texto": cands[i], "vezes": reps[i]} for i in ineg]
    return filtrar_sobre_live({"elogios": pos, "criticas": neg, "n_analisadas": sum(reps), "resumo_elogios": sl.get("resumo_elogios", ""),
                               "resumo_criticas": sl.get("resumo_criticas", ""), "fonte": fonte}, nomes_do_jogo(res))


def filtrar_sobre_live(sl, nomes_jogo):
    """Tira tudo que é opinião sobre jogador/jogo e recalcula as contas. Vale para a IA e para o código."""
    ign = []
    for lado in ("elogios", "criticas"):
        manter = []
        for x in sl.get(lado) or []:
            (manter if da_transmissao(x["texto"], nomes_jogo) else ign).append(x)
        sl[lado] = sorted(manter, key=lambda x: -x["vezes"])[:40]
    sl["n_elogios"], sl["n_criticas"] = sum(x["vezes"] for x in sl["elogios"]), sum(x["vezes"] for x in sl["criticas"])
    tot = sl["n_elogios"] + sl["n_criticas"]
    sl["pct_elogios"] = round(100 * sl["n_elogios"] / tot) if tot else None
    sl["ignoradas"] = sorted(ign, key=lambda x: -x["vezes"])[:15]
    sl["n_ignoradas"] = sum(x["vezes"] for x in ign)
    sl["filtro"] = 2
    return sl


FIM_CHAT = re.compile(r"fim de jogo|fim do jogo|fim da partida|final de jogo|acabou o jogo|acabou a partida|\bacabo+u+\b|apitou|terminou|"
                      r"[eé] campe[aã]o|campe[aã]o+|vit[oó]ria|game over|\bgg\b", re.I)


def fim_do_jogo(serie, marcos=None, narracao=None, msgs=None):
    """Quando o jogo acabou. Depois disso a audiência cai naturalmente: isso não é sinal de live ruim.
    Ordem de confiança: marcador que a pessoa apertou > narração > chat > queda contínua no fim da audiência."""
    pts = [p for p in serie or [] if p.get("espectadores")]
    if marcos and marcos.get("fim") is not None:
        t, fonte, prov = marcos["fim"], "você marcou o fim de jogo", False
    else:
        t = next((x["t"] for x in narracao or [] if "FIM DE JOGO" in (x.get("eventos") or [])), None)
        fonte, prov = "a narração disse que o jogo acabou", False
        if t is None and msgs:
            por_min, fim_min = collections.Counter(m["t"] // 60 for m in msgs), collections.Counter()
            for m in msgs:
                if FIM_CHAT.search(m["texto"]):
                    fim_min[m["t"] // 60] += 1
            ult = max(por_min) if por_min else 0
            cand = [mi for mi, v in fim_min.items() if v >= 12 and v >= 0.12 * por_min[mi] and mi >= 0.5 * ult]
            if cand:
                t, fonte = min(cand) * 60, "o chat começou a falar que o jogo acabou"
        if t is None and len(pts) >= 15:
            vals = [p["espectadores"] for p in pts]
            ini = int(0.6 * len(vals))
            k = max(range(ini, len(vals)), key=lambda i: vals[i])  # maior audiência do trecho final
            passos = list(zip(vals[k:], vals[k + 1:]))
            caindo = sum(1 for a, b in passos if b < a) / max(len(passos), 1)
            if len(vals) - k >= 4 and vals[-1] <= 0.75 * vals[k] and caindo >= 0.7:  # dali até o fim, só foi embora gente
                t, fonte, prov = pts[k]["t"], "a audiência só caiu do fim até o encerramento (provável fim do jogo)", True
    if t is None:
        return None
    out = {"t": t, "rotulo": fmt_tempo(t), "fonte": fonte, "provavel": prov}
    depois = [p for p in pts if p["t"] >= t]
    if len(depois) >= 2:
        a, b = depois[0]["espectadores"], depois[-1]["espectadores"]
        out.update(aud_no_fim=a, aud_final=b, queda_pct=round(100 * (a - b) / a) if a else 0, minutos=round((depois[-1]["t"] - t) / 60))
    return out


def resumo_audiencia(serie, fim=None):
    todos = [p for p in serie or [] if p.get("espectadores")]
    corte = fim["t"] + 30 if fim else None
    pts = [p for p in todos if corte is None or p["t"] <= corte] or todos
    out = {}
    if fim and len(pts) < len(todos):
        out["pos_jogo"] = fim
    if pts:
        meio = [p for p in pts if p["t"] >= 300] or pts  # ignora os primeiros 5 min (live ainda enchendo)
        top, low = max(pts, key=lambda p: p["espectadores"]), min(meio, key=lambda p: p["espectadores"])
        out.update(pico={"t": top["t"], "rotulo": fmt_tempo(top["t"]), "espectadores": top["espectadores"]},
                   menor={"t": low["t"], "rotulo": fmt_tempo(low["t"]), "espectadores": low["espectadores"]},
                   media=int(statistics.mean(p["espectadores"] for p in pts)))
    quedas = []
    for a, b in zip(pts, pts[1:]):
        if b["espectadores"] < a["espectadores"]:
            quedas.append({"de": a["t"], "ate": b["t"], "rotulo": f"{fmt_tempo(a['t'])}–{fmt_tempo(b['t'])}",
                           "saiu": a["espectadores"] - b["espectadores"], "antes": a["espectadores"], "depois": b["espectadores"],
                           "pct": round(100 * (a["espectadores"] - b["espectadores"]) / a["espectadores"], 1)})
    if quedas:
        out["saidas_top"] = sorted(quedas, key=lambda q: -q["saiu"])[:10]
    lk = [p for p in serie or [] if p.get("likes") is not None]
    ganhos = []
    for a, b in zip(lk, lk[1:]):
        if b["likes"] > a["likes"] and b["t"] > a["t"]:
            ganhos.append({"de": a["t"], "ate": b["t"], "rotulo": f"{fmt_tempo(a['t'])}–{fmt_tempo(b['t'])}",
                           "ganho": b["likes"] - a["likes"], "por_min": round((b["likes"] - a["likes"]) / ((b["t"] - a["t"]) / 60))})
    if ganhos:
        for g in ganhos:
            g["meio"] = (g["de"] + g["ate"]) // 2
            g["rotulo_meio"] = fmt_tempo(g["meio"])
        out["curtidas_top"] = sorted(ganhos, key=lambda g: -g["por_min"])[:10]
        out["curtidas_serie"] = [{"de": g["de"], "ate": g["ate"], "por_min": g["por_min"]} for g in ganhos]
        out["curtidas_total"] = lk[-1]["likes"]
        out["curtidas_ganhas"] = lk[-1]["likes"] - lk[0]["likes"]
    if lk and lk[-1].get("views"):
        out["views"] = lk[-1]["views"]
    return out


# ================= AVALIAÇÃO DA LIVE (0 a 10): 60% quantitativo + 40% qualitativo =================
PESOS_QUANT = {"retencao": 20, "engajamento": 15, "estabilidade": 10, "crescimento": 10, "participacao": 5}
PESOS_QUAL = {"conteudo": 10, "comunicacao": 10, "ritmo": 8, "interacao": 7, "organizacao": 5}
NOMES = {"retencao": "Retenção de audiência (aproximada)", "engajamento": "Engajamento no chat", "estabilidade": "Estabilidade da audiência",
         "crescimento": "Crescimento de espectadores", "participacao": "Participação de usuários únicos",
         "conteudo": "Qualidade do conteúdo", "comunicacao": "Comunicação e clareza", "ritmo": "Ritmo e dinamismo",
         "interacao": "Interação com o público", "organizacao": "Organização e consistência"}
CATEGORIAS = {
    "esportes": ("Esportes", {"conteudo": "o jogo/evento entregou emoção e momentos marcantes, e a transmissão aproveitou isso",
                              "comunicacao": "narração e comentários claros, informativos e no tom certo",
                              "ritmo": "a transmissão manteve energia nos lances e não ficou arrastada nas pausas (intervalo, jogo parado)",
                              "interacao": "a transmissão conversou com o chat (leu mensagens, respondeu, puxou enquetes)",
                              "organizacao": "pré-jogo, jogo e pós-jogo bem conduzidos, sem problemas técnicos (delay, imagem, som)"}),
    "entretenimento": ("Entretenimento", {"conteudo": "humor e originalidade; capacidade de prender a atenção",
                                          "comunicacao": "apresentadores claros e carismáticos", "ritmo": "dinamismo, sem buracos",
                                          "interacao": "envolvimento do público e resposta ao chat", "organizacao": "roteiro e quadros bem encaixados"}),
    "podcast": ("Podcast", {"conteudo": "profundidade da conversa e qualidade dos argumentos", "comunicacao": "clareza e escuta entre os participantes",
                            "ritmo": "ritmo da conversa, sem enrolação", "interacao": "perguntas e participação do público",
                            "organizacao": "pauta clara e assuntos bem divididos"}),
    "games": ("Games", {"conteudo": "entretenimento da partida e das reações", "comunicacao": "explicação do que acontece no jogo",
                        "ritmo": "continuidade, sem tempo morto", "interacao": "envolvimento da audiência e resposta ao chat",
                        "organizacao": "consistência e qualidade técnica"}),
    "educacao": ("Educação", {"conteudo": "valor do que foi ensinado", "comunicacao": "clareza e didática", "ritmo": "capacidade de manter a atenção",
                              "interacao": "resposta às dúvidas do chat", "organizacao": "sequência lógica do conteúdo"}),
    "financas": ("Finanças", {"conteudo": "profundidade e precisão das informações", "comunicacao": "clareza das explicações",
                              "ritmo": "ritmo adequado ao tema", "interacao": "resposta às perguntas do público", "organizacao": "organização dos assuntos"}),
}
FAIXAS = [(2.0, "Muito ruim"), (4.0, "Ruim"), (5.5, "Abaixo da média"), (6.9, "Regular"), (7.9, "Boa"), (8.9, "Muito boa"), (9.5, "Excelente"), (10.0, "Excepcional")]


def classificar(nota):
    return next(r for lim, r in FAIXAS if round(nota, 1) <= lim)


def categoria_de(c_cat, titulo, ia):
    if c_cat in CATEGORIAS:
        return c_cat, "escolhida"
    sug = str(((ia or {}).get("avaliacao") or {}).get("categoria", "")).lower()
    if sug in CATEGORIAS:
        return sug, "detectada pela IA"
    if re.search(r"\bx\b|vs|copa|liga|campeonato|jogo|final|rodada|open|match|gp\b", titulo or "", re.I):
        return "esportes", "detectada pelo título"
    return "entretenimento", "padrão"


def clamp(x, a=0.0, b=10.0):
    return round(max(a, min(b, x)), 1)


def metricas_quant(res):
    """Cada métrica: nota 0-10 com a conta escrita. Sem dados suficientes, a métrica fica fora (não é inventada)."""
    fim = res.get("fim_jogo")
    serie = [p for p in res.get("serie") or [] if p.get("espectadores") and (not fim or p["t"] <= fim["t"] + 30)]
    aud, mt, cm = res.get("audiencia") or {}, res.get("metricas") or {}, res.get("comunidade") or {}
    out, fora = {}, []
    if fim and fim.get("queda_pct") is not None:
        fora.append(f"Pós-jogo: o jogo acabou aos {fim['rotulo']} ({fim['fonte']}). Depois disso a audiência caiu {fim['queda_pct']}% "
                    f"em {fim.get('minutos', 0)} min, o que é normal no fim de uma live. Essa queda NÃO entra na retenção, na estabilidade nem no crescimento.")
    dur_min = len(serie)
    if len(serie) < 10:
        fora.append(f"Retenção, estabilidade e crescimento: precisam de 10 minutos ou mais de audiência medida (foram {len(serie)})")
    else:
        esp = [p["espectadores"] for p in serie]
        pico, media = max(esp), statistics.mean(esp)
        fim = statistics.mean(esp[-3:])
        r_med, r_fim = media / pico, fim / pico
        r = 0.6 * r_med + 0.4 * r_fim
        out["retencao"] = {"nota": clamp((r - 0.40) / 0.55 * 10),
                           "conta": f"em média {round(100 * r_med)}% do pico ficou assistindo e {round(100 * r_fim)}% ainda estava no {'fim do jogo' if fim else 'fim'} "
                                    f"(pico {n_br(pico)}). 40% = 0 · 95% = 10. Aproximada: a retenção real só o dono do canal vê."}
        cv = statistics.pstdev(esp) / media
        quedas = [(a - b) / a for a, b in zip(esp, esp[1:]) if b < a]
        q_max = max(quedas, default=0)
        bruscas = sum(1 for q in quedas if q >= 0.10)
        out["estabilidade"] = {"nota": clamp(10 - min(5, cv / 0.30 * 5) - min(3, bruscas) - (1.5 if q_max >= 0.25 else 0)),
                               "conta": f"variação de {round(100 * cv)}% em torno da média (30% tira 5 pontos); {bruscas} queda(s) brusca(s) de 10% ou mais em 1 min (−1 cada, até −3)"
                                        f"{f'; maior queda: {round(100 * q_max)}%' if q_max else ''}{' (−1,5)' if q_max >= 0.25 else ''}"}
        k = max(2, len(esp) // 5)
        ini, fim5 = statistics.mean(esp[:k]), statistics.mean(esp[-k:])
        g = (fim5 - ini) / ini
        out["crescimento"] = {"nota": clamp(5 + g / 0.40 * 5),
                              "conta": f"de {n_br(ini)} no começo da captura para {n_br(fim5)} no fim ({'+' if g >= 0 else ''}{round(100 * g)}%). "
                                       f"Estável = 5 · +40% = 10 · −40% = 0"}
    restrito = cm.get("modo") in ("membros_provavel", "restrito_provavel")
    if cm.get("modo") == "membros_confirmado":  # só tira a métrica se o modo só membros cobriu 30% ou mais da captura
        ini_c = res.get("offset", 0)
        fim_c = ini_c + len(res.get("linha") or []) * 60
        coberto = sum(max(0, min(m["ate"] if m["ate"] is not None else fim_c, fim_c) - max(m["de"] if m["de"] is not None else ini_c, ini_c))
                      for m in cm.get("modo_membros", []))
        restrito = fim_c > ini_c and coberto / (fim_c - ini_c) >= 0.30
    media_aud = aud.get("media")
    minutos_chat = len(res.get("linha") or [])
    if not media_aud or minutos_chat < 10:
        fora.append("Engajamento e participação: precisam de 10 minutos de chat e da audiência medida")
    elif restrito:
        fora.append("Engajamento e participação: o chat estava restrito (só membros ou modo lento), então não medem o público todo")
    else:
        e = mt.get("msgs_por_minuto", 0) / (media_aud / 1000)
        pess = cm.get("pessoas") or 0
        mpp = (cm.get("msgs_por_pessoa") or 0)
        nota_e = 5 + 2.5 * math.log2(max(e, 1e-3) / 1.0)
        if cm.get("pct_top10") and cm["pct_top10"] >= 60:
            nota_e -= 1  # muita mensagem de pouca gente não é engajamento amplo
        out["engajamento"] = {"nota": clamp(nota_e),
                              "conta": f"{br_num(round(e, 2))} mensagens por minuto a cada mil espectadores (1 = nota 5; dobro = +2,5)"
                                       + (f"; {cm['pct_top10']}% das mensagens vieram de 10% das pessoas (−1)" if cm.get("pct_top10", 0) >= 60 else "")
                                       + ". Já normalizado pela audiência e pela duração."}
        if pess:
            p = 100 * pess / media_aud
            out["participacao"] = {"nota": clamp(5 + 2.5 * math.log2(max(p, 1e-3) / 1.0)),
                                   "conta": f"{n_br(pess)} pessoas diferentes comentaram = {br_num(round(p, 2))}% da audiência média (1% = 5; 4% = 10). "
                                            f"Em média {br_num(mpp)} mensagens por pessoa."}
        else:
            fora.append("Participação: capturas antigas não contavam pessoas diferentes")
    return out, fora


def avaliar_live(res, ia, cat_pedida="auto"):
    quant, fora = metricas_quant(res)
    av = (ia or {}).get("avaliacao") or {}
    cat, origem = categoria_de(cat_pedida, res.get("titulo") or (res.get("video") or {}).get("titulo"), ia)
    tem_narr = bool(res.get("narracao"))
    pouca = res.get("total", 0) < 300 and not tem_narr
    qual = {}
    for k in PESOS_QUAL:
        x = (av.get("criterios") or {}).get(k) or {}
        try:
            nota = float(x.get("nota"))
        except (TypeError, ValueError):
            continue
        if not str(x.get("justificativa", "")).strip():
            continue  # regra: toda nota precisa de justificativa
        bruta = clamp(nota)
        fator = 0.5 if pouca else (0.75 if not tem_narr else 1.0)  # sem evidência forte, nada de notas extremas
        qual[k] = {"nota": clamp(5 + (bruta - 5) * fator), "nota_ia": bruta, "conta": x.get("justificativa", ""), "evidencia": x.get("evidencia", "")}
    if not qual:
        fora.append("Parte qualitativa (40%): a IA não avaliou esta live (sem IA ou resposta incompleta)")
    elif not tem_narr:
        fora.append("Parte qualitativa feita só com o chat (a narração não foi ouvida): as notas da IA foram puxadas para perto de 5 "
                    + ("pela metade" if pouca else "em 25%") + ", para não dar nota extrema sem evidência")

    def media_pond(d, pesos):
        tot = sum(pesos[k] for k in d)
        return (round(sum(d[k]["nota"] * pesos[k] for k in d) / tot, 1), tot) if tot else (None, 0)
    nq, peso_q = media_pond(quant, PESOS_QUANT)
    nl, peso_l = media_pond(qual, PESOS_QUAL)
    if peso_q < 30:  # regra 1: pelo menos metade do peso quantitativo
        if nq is not None:
            fora.append(f"Parte quantitativa não entrou: só {peso_q} de 60 pontos de peso tinham dados")
        nq = None
    if nq is not None and nl is not None:
        final, tipo = round(nq * 0.6 + nl * 0.4, 1), "completa"
    elif nq is not None:
        final, tipo = nq, "só quantitativa"
    elif nl is not None and peso_l >= 20:
        final, tipo = None, "insuficiente"
    else:
        final, tipo = None, "insuficiente"
    tl = lambda s: tempo_em_seg(s)
    def momentos(lst):
        out = []
        for m in (lst or [])[:5]:
            if isinstance(m, dict):
                out.append({"t": tl(m.get("horario")), "o_que": m.get("o_que", ""), "evidencia": m.get("evidencia", "")})
        return out
    def peso_txt(d, pesos):
        return [{"chave": k, "nome": NOMES[k], "peso": pesos[k], **d[k]} for k in pesos if k in d] + \
               [{"chave": k, "nome": NOMES[k], "peso": pesos[k], "nota": None} for k in pesos if k not in d]
    return {"modelo": 3, "nota": final, "classe": classificar(final) if final is not None else "Dados insuficientes", "tipo": tipo,
            "quant": nq, "qual": nl, "itens_quant": peso_txt(quant, PESOS_QUANT), "itens_qual": peso_txt(qual, PESOS_QUAL),
            "categoria": cat, "categoria_nome": CATEGORIAS[cat][0], "categoria_origem": origem, "fora": fora,
            "fortes": [str(x) for x in (av.get("pontos_fortes") or [])][:6], "fracos": [str(x) for x in (av.get("pontos_fracos") or [])][:6],
            "melhores": momentos(av.get("melhores_momentos")), "melhorar": momentos(av.get("momentos_melhorar")),
            "recomendacoes": [str(x) for x in (av.get("recomendacoes") or [])][:6], "narracao_ouvida": tem_narr}


def comparar_lives(res):
    """Compara com as lives anteriores do mesmo canal avaliadas pelo site."""
    cid = (res.get("video") or {}).get("canal_id")
    if not cid:
        return None
    ant = []
    try:
        for x in listar():
            av = x.get("avaliacao") or {}
            if x.get("id") != res.get("id") and x.get("fonte") == "chat" and (x.get("video") or {}).get("canal_id") == cid and av.get("nota") is not None:
                ant.append(x)
    except Exception:
        return None
    if not ant:
        return {"anteriores": []}
    ant.sort(key=lambda x: -x.get("criado_em", 0))
    ult = ant[0]["avaliacao"]
    atual = res.get("avaliacao") or {}
    deltas = []
    for grupo in ("itens_quant", "itens_qual"):
        antes = {i["chave"]: i.get("nota") for i in ult.get(grupo, [])}
        for i in atual.get(grupo, []):
            if i.get("nota") is not None and antes.get(i["chave"]) is not None:
                deltas.append({"nome": i["nome"], "antes": antes[i["chave"]], "agora": i["nota"], "dif": round(i["nota"] - antes[i["chave"]], 1)})
    return {"anteriores": [{"titulo": x.get("titulo"), "data": x.get("criado_em"), "nota": x["avaliacao"]["nota"], "id": x["id"]} for x in ant[:5]],
            "ultima": {"titulo": ant[0].get("titulo"), "nota": ult["nota"]},
            "evolucao": round(atual["nota"] - ult["nota"], 1) if atual.get("nota") is not None else None,
            "deltas": sorted(deltas, key=lambda d: -abs(d["dif"]))}


def escala(x):
    """Converte "quantas vezes o normal" em nota: metade do normal = 0 · normal = 5 · dobro do normal = 10."""
    return round(max(0.0, min(10.0, 5 + 5 * math.log2(max(x, 1e-6)))), 1)


def historico_canal(res):
    """Retenção e conversa das outras lives deste canal já capturadas pelo site (régua própria)."""
    cid, eu = (res.get("video") or {}).get("canal_id"), res.get("id")
    ret, conv = [], []
    if not cid:
        return ret, conv
    try:
        for x in listar():
            if x.get("id") == eu or x.get("fonte") != "chat" or (x.get("video") or {}).get("canal_id") != cid:
                continue
            a = x.get("audiencia") or {}
            if a.get("media") and a.get("pico") and len(x.get("serie") or []) >= 10:
                ret.append(a["media"] / a["pico"]["espectadores"])
                conv.append((x.get("metricas") or {}).get("msgs_por_minuto", 0) / (a["media"] / 1000))
    except Exception:
        pass
    return ret, conv


def nota_engajamento(res, ia):
    """Nota de 0 a 10 em que 5 = o normal do próprio canal. Só entra o que dá para comparar com o canal."""
    partes, fora = [], []
    chat = res.get("fonte") == "chat"
    k = res.get("canal") or {}
    if k.get("outlier") is not None:
        partes.append({"chave": "audiencia", "nome": "Audiência", "nota": escala(k["outlier"]),
                       "detalhe": f"{n_br(res['video'].get('views'))} views = {br_num(k['outlier'])}x o normal de {k['nome_formato']} do canal ({n_br(k['mediana_views'])})"
                                  + (" · a live ainda pode crescer" if chat and k.get("dias_no_ar", 9) < 1 else "")})
        partes.append({"chave": "curtidas", "nome": "Curtidas e comentários", "nota": escala(k["eng_rel"]),
                       "detalhe": f"{br_num(k['eng'])}% das views curtiram ou comentaram; o normal do canal é {br_num(k['mediana_eng'])}% ({br_num(k['eng_rel'])}x)"})
    else:
        fora.append("Audiência e curtidas: não deu para comparar com o canal (" + (k.get("aviso") or "sem dados do canal") + ")")
    aud, mt = res.get("audiencia") or {}, res.get("metricas") or {}
    ret_h, conv_h = historico_canal(res)
    if chat and aud.get("media") and aud.get("pico") and len(res.get("serie") or []) >= 10:
        ret = aud["media"] / aud["pico"]["espectadores"]
        conv = mt.get("msgs_por_minuto", 0) / (aud["media"] / 1000)
        if len(ret_h) >= 3:
            base = statistics.median(ret_h)
            partes.append({"chave": "ficou", "nome": "Quem ficou", "nota": escala(ret / base),
                           "detalhe": f"média de {n_br(aud['media'])} assistindo para um pico de {n_br(aud['pico']['espectadores'])} ({round(100 * ret)}%); nas outras {len(ret_h)} lives capturadas do canal: {round(100 * base)}%"})
            if conv_h and statistics.median(conv_h) > 0 and (res.get("comunidade") or {}).get("modo", "aberto") == "aberto":
                bc = statistics.median(conv_h)
                partes.append({"chave": "conversa", "nome": "Conversa no chat", "nota": escala(conv / bc),
                               "detalhe": f"{br_num(round(conv, 2))} mensagens por minuto a cada mil pessoas; nas outras lives do canal: {br_num(round(bc, 2))}"})
        else:
            fora.append(f"Quem ficou e conversa no chat: entram na nota quando o site tiver 3 lives deste canal capturadas por 10 minutos ou mais (tem {len(ret_h)}). "
                        f"Nesta: {round(100 * ret)}% do pico ficou assistindo em média; {br_num(round(conv, 2))} mensagens por minuto a cada mil pessoas")
    elif chat:
        fora.append("Quem ficou: a captura foi curta demais para medir a audiência (precisa de 10 minutos ou mais)")
    sl = res.get("sobre_live") or {}
    tot = (sl.get("n_elogios") or 0) + (sl.get("n_criticas") or 0)
    if tot >= 10 and sl.get("pct_elogios") is not None:
        partes.append({"chave": "opiniao", "nome": "Opinião sobre a " + ("transmissão" if chat else "produção"),
                       "nota": round(sl["pct_elogios"] / 10, 1),
                       "detalhe": f"{sl['pct_elogios']}% elogios e {100 - sl['pct_elogios']}% críticas entre {n_br(tot)} mensagens sobre a {'transmissão (narração, câmera, imagem, som, delay, propaganda)' if chat else 'produção do vídeo/canal'} (metade e metade = 5)"
                                  + (f". {n_br(sl['n_ignoradas'])} mensagens sobre jogador ou jogo foram ignoradas" if sl.get("n_ignoradas") else "")})
    else:
        fora.append("Opinião sobre a transmissão: menos de 10 mensagens elogiando ou criticando a transmissão em si (crítica a jogador ou ao jogo não conta)")
    cm = res.get("comunidade") or {}
    if cm.get("modo") in ("membros_confirmado", "membros_provavel"):
        per = "; ".join(f"de {fmt_tempo(m['de']) if m['de'] is not None else 'antes da captura'} a {fmt_tempo(m['ate']) if m['ate'] is not None else 'o fim da captura'}"
                        for m in cm.get("modo_membros", []))
        fora.append("Chat " + (f"ficou em modo SÓ PARA MEMBROS ({per})" if cm["modo"] == "membros_confirmado" else
                               f"provavelmente estava em modo SÓ PARA MEMBROS ({cm.get('pct_membros')}% das mensagens eram de membros)") +
                    ": nesse período quem não é membro não podia comentar, então os números de chat não medem o público todo")
    elif chat and aud.get("media") and mt.get("msgs_por_minuto") is not None and mt["msgs_por_minuto"] / (aud["media"] / 1000) < 0.2:
        fora.append("Atenção: o YouTube entregou poucas mensagens para o tamanho da audiência (chat em modo lento, só para inscritos ou filtrado). "
                    "Os números de chat desta live ficam subestimados")
    if not partes:
        return {"nota": None, "rotulo": "sem dados", "partes": [], "fora": fora}
    nota = round(statistics.mean(p["nota"] for p in partes), 1)
    rotulo = ("muito acima do normal" if nota >= 7.5 else "acima do normal" if nota >= 5.8 else
              "normal para o canal" if nota >= 4.2 else "abaixo do normal" if nota >= 2.5 else "muito abaixo do normal")
    return {"nota": nota, "rotulo": rotulo, "partes": partes, "fora": fora, "modelo": 2}


def n_br(x):
    return f"{int(x or 0):,}".replace(",", ".")


def br_num(x):
    return str(x).replace(".", ",")


def analisar_chat(info, msgs, por_minuto):
    """Acha os minutos em que o chat explodiu (comparado com o ritmo normal ao redor) e o que foi dito neles."""
    mins = [int(k) for k, v in por_minuto.items() if v]
    ini = min(mins, default=0)  # captura pode começar no meio da live: a régua só olha o trecho capturado
    n = max(mins, default=0) - ini + 1
    linha = [por_minuto.get(str(ini + i), 0) for i in range(n)]
    base = []
    for i in range(n):
        viz = linha[max(0, i - 10):i] + linha[i + 1:i + 11]
        if len(viz) < 6:
            viz = linha[:i] + linha[i + 1:]
        base.append(max(statistics.median(viz) if viz else 1, 1))
    score = [linha[i] / base[i] for i in range(n)]
    cand = [i for i in range(n) if linha[i] >= 10 and score[i] >= 1.6 and linha[i] == max(linha[max(0, i - 1):i + 2])]
    cand.sort(key=lambda i: -score[i])
    esc = []
    for i in cand:
        if all(abs(i - e) >= 3 for e in esc):
            esc.append(i)
        if len(esc) == 6:
            break
    esc.sort()
    por_min_msgs = collections.defaultdict(list)
    for m in msgs:
        por_min_msgs[m["t"] // 60 - ini].append(m)
    geral = collections.Counter(dict(palavras([m["texto"] for m in msgs], 400)))
    total = max(len(msgs), 1)
    momentos = []
    for k, i in enumerate(esc, 1):
        ms = [m for j in (i - 1, i, i + 1) for m in por_min_msgs.get(j, [])]
        pal = palavras([m["texto"] for m in ms], 30)
        dist = sorted(((w, c) for w, c in pal if c >= 3 and c / max(len(ms), 1) > 3 * geral.get(w, 0) / total),
                      key=lambda x: -x[1])[:8]
        rep = collections.Counter(normaliza(m["texto"]) for m in ms)
        amostra = [{"texto": t, "likes": q} for t, q in rep.most_common(40)]
        momentos.append({"id": f"M{k}", "inicio": (ini + i) * 60, "rotulo": fmt_tempo((ini + i) * 60), "citacoes": len(ms), "likes": 0,
                         "acima": round(score[i], 1), "palavras": pal[:6], "distintas": dist, "amostra": amostra})
    if momentos:
        mx = max(m["acima"] for m in momentos)
        for m in momentos:
            m["prioridade"] = round(100 * m["acima"] / mx)
    coms = [{"texto": m["texto"], "likes": 0, "respostas": 0, "t": m["t"]} for m in sorted(msgs, key=lambda m: m["t"])]
    rep = collections.Counter(normaliza(m["texto"]) for m in msgs)
    supers = [m["texto"] for m in msgs if m.get("super")][:10]
    por_barra = collections.defaultdict(list)
    vistos = collections.defaultdict(set)
    for m in msgs:
        i = m["t"] // 60 - ini
        k = normaliza(m["texto"])
        if 0 <= i < n and len(por_barra[i]) < 25 and k not in vistos[i]:
            vistos[i].add(k)
            por_barra[i].append(m["texto"][:160])
    def separados(ordem, k=10, dist=3):
        out = []
        for i in ordem:
            if all(abs(i - j) >= dist for j in out):
                out.append(i)
            if len(out) == k:
                break
        return out
    item = lambda i: {"i": i, "t": (ini + i) * 60, "rotulo": fmt_tempo((ini + i) * 60), "msgs": linha[i],
                      "exemplos": por_barra.get(i, [])[:3]}
    picos10 = [item(i) for i in separados(sorted(range(n), key=lambda i: -linha[i]))]
    meio = [i for i in range(2, n - 2) if linha[i] > 0] or list(range(n))  # ignora a ponta da captura (minutos incompletos)
    vales10 = [item(i) for i in separados(sorted(meio, key=lambda i: linha[i]))]
    ev_chat = eventos_do_chat(msgs, ini)
    for m in momentos:
        perto = [e for e in ev_chat if m["inicio"] - 90 <= e["t"] <= m["inicio"] + 150]
        m["eventos"] = sorted({e["evento"] for e in perto})
        m["eventos_chat"] = [f"{e['evento']} ({e['n']} mensagens às {e['rotulo']})" for e in perto]
    return {"video": info, "total": len(msgs), "passo": 60, "offset": ini * 60, "linha": linha, "momentos": momentos, "fonte": "chat",
            "picos10": picos10, "vales10": vales10,
            "eventos_chat": ev_chat, "textos_por_barra": {str(k): v for k, v in por_barra.items()},
            "sobre_live_cand": falas_sobre_live([m["texto"] for m in msgs]),
            "acima_linha": [round(x, 2) for x in score],
            "metricas": {"msgs_por_minuto": round(sum(linha) / max(n, 1), 1), "pico_por_minuto": max(linha or [0]),
                         "minutos": n, "superchats": len([m for m in msgs if m.get("super")])},
            "conversas": [], "com_minutagem": 0, "pct_minutagem": 0, "superchats": supers,
            "top_comentarios": [{"texto": t, "likes": q, "respostas": 0} for t, q in rep.most_common(15)],
            "palavras": palavras([m["texto"] for m in msgs], 15),
            "emojis": collections.Counter(e for m in msgs for e in EMOJI.findall(m["texto"])).most_common(8),
            "bigramas": bigramas([m["texto"] for m in msgs]), "sinais": sinais(coms), "nomes": nomes(coms), "ritmo": None,
            "amostra_geral": [m["texto"] for m in random.Random(1).sample(msgs, min(200, len(msgs)))]}


def normaliza(t):
    t = re.sub(r"(.)\1{2,}", r"\1\1", t.strip().lower())
    return re.sub(r"\s+", " ", t)[:120]


def analisar_captura(c):
    if not c["msgs"]:
        raise ValueError("Nenhuma mensagem foi capturada. O chat pode estar desativado ou só para membros.")
    c.update(status="analisando", etapa=f"Analisando {c['n']:,} mensagens do chat...".replace(",", "."))
    guardar_captura(c)
    info = {"id": "demo" if c.get("demo") else id_do_video(c["link"]), "titulo": c["titulo"], "canal": c.get("canal", ""),
            "canal_id": c.get("canal_id", ""), "live": True,
            "duracao": (max((int(k) for k in c["por_minuto"]), default=0) + 1) * 60, "views": 0, "likes": 0,
            "n_comentarios": 0, "publicado_ts": c.get("inicio_live")}
    if not c.get("demo"):
        try:
            v = info_live(info["id"])
            st = v.get("statistics", {})
            dur_vod = duracao_iso((v.get("contentDetails") or {}).get("duration"))
            if dur_vod and dur_vod > 60:
                info["duracao"] = dur_vod  # a live acabou: usa a duração da gravação
            info.update(canal=v["snippet"].get("channelTitle", ""), views=int(st.get("viewCount", 0)),
                        likes=int(st.get("likeCount", 0)), n_comentarios=int(st.get("commentCount", 0)))
        except Exception:
            pass
    serie = c.get("serie") or []
    ult = next((p for p in reversed(serie) if p.get("likes") is not None), None)
    if ult:  # se o YouTube não devolver os números no fim, usa a última medição da captura
        if not info.get("likes"):
            info["likes"] = ult["likes"]
        if not info.get("views") and ult.get("views"):
            info["views"] = ult["views"]
    res = analisar_chat(info, c["msgs"], c["por_minuto"])
    res["serie"] = serie
    res["fim_jogo"] = fim_do_jogo(serie, c.get("marcos"), c.get("narracao"), c["msgs"])
    res["audiencia"] = resumo_audiencia(res["serie"], res["fim_jogo"])
    if res["audiencia"].get("views") and not info.get("views"):
        info["views"] = res["audiencia"]["views"]
    res["comunidade"] = resumo_comunidade(c, res)
    res["categoria"] = c.get("categoria", "auto")
    try:
        res["radar"] = radar_de_captura(c, "tudo")
        res["radar_fases"] = {k: radar_de_captura(c, k) for k, *_ in FASES if janela_fase(c.get("marcos") or {}, k)}
    except Exception as e:
        res["radar"] = {"vazio": True, "n": 0, "aviso": f"O Radar falhou: {type(e).__name__}"}
    res["marcos"] = {k: {"t": v, "rotulo": fmt_tempo(v)} for k, v in (c.get("marcos") or {}).items()}
    res["briefings"] = c.get("briefings") or []
    res["amostra_briefing"] = [m["texto"][:140] for m in random.Random(3).sample(c["msgs"], min(150, len(c["msgs"])))]
    narr = c.get("narracao") or []
    if narr:
        res["narracao"] = narr[-400:]
        for m in res["momentos"]:
            perto = narracao_perto(narr, m["inicio"])
            m["narracao"] = [x["texto"] for x in perto][:8]
            m["eventos"] = sorted(set(m.get("eventos", [])) | {e for x in perto for e in x.get("eventos", [])})
    job_id = "live_" + c["id"][4:]
    JOBS[job_id] = job = {"status": "rodando", "etapa": "Analisando o chat..."}
    c["job"] = job_id
    finalizar(job, job_id, info, res, c["titulo"], c["link"], bool(c.get("demo")), c["manual"])
    if c.get("comunidade"):
        c["comunidade"]["autores"] = {}  # os códigos já foram resumidos na análise
    c.update(status="pronto", etapa="Pronto. A análise do chat está no histórico.", msgs=[])
    guardar_captura(c)  # guarda só o resumo; as mensagens ficam dentro da análise (amostras)


# ================= RADAR DA TORCIDA: escutar → interpretar → direcionar → ativar =================
# Tudo aqui é contado pelo código (rápido, sem gastar IA). A IA só entra no briefing, quando a produção pede.
TEMAS_RADAR = [
    ("Arbitragem e VAR", r"\bju[ií]z|[aá]rbitr|\bvar\b|roubad|roubo|impedi|\bfalta\b|cart[aã]o|amarel|p[eê]nalti|expuls"),
    ("Gols e finalizações", r"\bgo{1,}l+\b|golaç|chut|finaliz|\btrave\b|na trave|quase|cabeceio|cabe[cç]ada"),
    ("Goleira/goleiro e defesas", r"goleir|defes[ae]|defendeu|salvou|pared[aã]o|muralha|espalm"),
    ("Substituições e técnico", r"substitu|\btroca|\btrocar|\btira[r]? (o|a)\b|\bentra[r]?\b|\bbanco\b|t[eé]cnic|treinador|escala[cç]"),
    ("Narração e transmissão", r"narra|comentarist|transmiss|c[aâ]mera|imagem|\bsom\b|[aá]udio|delay|travand|travou|propaganda|an[uú]ncio|replay"),
    ("Resultado e palpites", r"palpite|placar|\b\d\s*x\s*\d\b|vai ganhar|vai perder|classific|eliminad|campe[aã]|vit[oó]ria|derrota|empate"),
    ("Torcida e clima", r"torcida|est[aá]dio|arquibancad|festa|clima|torcedor"),
    ("Dúvidas sobre regras", r"\bregra|pode isso|por ?que (foi|deu|anulou|n[aã]o valeu)|como funciona|o que [eé] (o )?var|n[aã]o entendi"),
    ("Humor e memes", r"k{3,}|😂|🤣|💀|\bmeme|rs{2,}|haha"),
]
TEMAS_RADAR = [(n, re.compile(rx, re.I)) for n, rx in TEMAS_RADAR]
REACOES = {
    "entusiasmo": ("Entusiasmo", re.compile(r"\bgo{2,}l|\bvamo+s?\b|\bbora+\b|que lance|lind[oa]|brab[oa]|monstr|🔥|❤|👏|💚|💛|incr[ií]vel|sensacional|aa{3,}|uhu+|isso+ ", re.I)),
    "frustracao": ("Frustração", re.compile(r"n[aã]o acredit|que raiva|absurd|rid[ií]cul|\bpqp\b|\baff+|🤬|😡|😤|horr[ií]vel|\blixo\b|vergonh|desastr|que fase|perdeu|errou|n[aã]o d[aá]", re.I)),
    "surpresa": ("Surpresa", re.compile(r"\bque+\?*$|\bnossa+\b|caramba|meu deus|como assim|\bo+ loco|😱|😮|🤯|\bwtf\b|inacredit|n[aã]o pode ser", re.I)),
    "humor": ("Humor", re.compile(r"k{3,}|😂|🤣|💀|rs{2,}|haha", re.I)),
}
PERGUNTA = re.compile(r"\?|^\s*(qual|quem|quando|onde|como|por ?qu[eê]|cad[eê]|algu[eé]m sabe|o que)\b", re.I)
SPAM = re.compile(r"https?://|www\.|\.com\b|inscreva|se inscrev|sigam|me segue|pix|ganhe|promo[cç]", re.I)
LIMPA_NUVEM = STOP | GENERICOS | set("kkk aaa ksk hahaha vamo bora gente tudo agora hoje ainda nada todo toda pode vamos esse essa isso aqui ali "
                                    "vai vou tava tão tao bem mal pra pro pras pros ele ela eles elas live chat galera".split())


def _toks(texto):
    out = []
    for w in re.split(r"[^\wÀ-ÿ]+", MINUTAGEM.sub(" ", texto.lower())):
        w = re.sub(r"(.)\1{2,}", r"\1", w)
        if len(w) > 2 and not w.isdigit() and w not in LIMPA_NUVEM and not re.fullmatch(r"k+|a+h*|h[aeu]+", w):
            out.append(w)
    return out


def limpar_msgs(msgs):
    """Tira spam/links e o flood: a mesma pessoa repetindo a mesma frase conta uma vez só."""
    vistos, out, spam, flood = set(), [], 0, 0
    for m in msgs:
        tx = m.get("texto") or ""
        if SPAM.search(tx):
            spam += 1
            continue
        k = (m.get("a") or id(m), normaliza(tx))
        if m.get("a") and k in vistos:
            flood += 1
            continue
        vistos.add(k)
        out.append(m)
    return out, spam, flood


CORRENTE = re.compile(r"copi[ae] e cola|cola no chat|manda (pra|para) \d+|compartilh\w*|sen[aã]o (d[aá]|vai)", re.I)
STOP_MOD = {"que", "não", "nao", "pra", "para", "com", "uma", "isso", "esse", "essa", "mais", "muito", "aqui", "porque", "quando", "vocês", "voces", "tudo", "todo", "como", "kkkk", "kkk"}


def termo_bloqueio(tx, link):
    """Sugere o termo para a lista de palavras bloqueadas do YouTube."""
    if link:
        u = re.search(r"https?://([^/\s]+)|(www\.[^\s/]+)|([\w-]+\.com\b)", tx, re.I)
        if u:
            return next(g for g in u.groups() if g).lower()
        m = SPAM.search(tx)
        return m.group(0).lower() if m else tx[:30].lower()
    c = CORRENTE.search(tx)
    if c:
        return c.group(0).lower()
    pal = re.findall(r"[\wÀ-ÿ@]+", tx.lower())
    return " ".join(pal[:4]) if pal else normaliza(tx)[:30]


def possiveis_spams(msgs, k=10):
    """Mensagens que parecem spam, para a moderação revisar e, se quiser, bloquear no YouTube.
    Três sinais: link/propaganda; a mesma pessoa repetindo a mesma frase muitas vezes (flood);
    o mesmo texto longo copiado por várias pessoas (corrente). Não mostra nome de ninguém."""
    g = {}
    for m in msgs:
        tx = (m.get("texto") or "").strip()
        if not tx:
            continue
        key = normaliza(tx)[:160]
        x = g.setdefault(key, {"texto": tx[:160], "n": 0, "por": collections.defaultdict(list), "t": m.get("t", 0),
                               "link": bool(SPAM.search(tx))})
        x["n"] += 1
        x["por"][m.get("a") or "?"].append(m.get("t", 0))
    out = []
    for x in g.values():
        pessoas = len(x["por"])
        # flood: a mesma pessoa mandando a mesma frase 4+ vezes em 2 minutos
        rajada = 0
        for a, ts_ in x["por"].items():
            if a == "?":
                continue
            ts_ = sorted(ts_)
            j = 0
            for i in range(len(ts_)):
                while ts_[i] - ts_[j] > 120:
                    j += 1
                rajada = max(rajada, i - j + 1)
        motivos = []
        if x["link"]:
            motivos.append("link ou propaganda")
        if rajada >= 5:
            motivos.append(f"a mesma pessoa mandou {rajada} vezes em 2 minutos")
        if pessoas >= 3 and (CORRENTE.search(x["texto"]) or len(x["texto"]) >= 70):
            motivos.append(f"corrente copiada por {pessoas} pessoas")
        if not motivos:
            continue
        out.append({"texto": x["texto"], "n": x["n"], "pessoas": pessoas, "t": x["t"], "rotulo": fmt_tempo(x["t"]),
                    "motivo": "; ".join(motivos), "termo": termo_bloqueio(x["texto"], x["link"])})
    out.sort(key=lambda o: -o["n"])
    return out[:k]


def grupos_perguntas(msgs, k=10):
    grupos = []  # cada grupo: tokens, n, exemplo, t
    for m in msgs:
        tx = m["texto"]
        if not PERGUNTA.search(tx) or len(tx) < 8 or SINAIS["rever"][1].search(tx):
            continue
        ts = set(_toks(tx))
        if not ts:
            continue
        for g in grupos:
            if len(ts & g["toks"]) / len(ts | g["toks"]) >= 0.5:
                g["n"] += 1
                g["toks"] |= ts if len(g["toks"]) < 8 else set()
                break
        else:
            if len(grupos) < 3000:
                grupos.append({"toks": ts, "n": 1, "texto": tx[:160], "t": m["t"]})
    grupos.sort(key=lambda g: -g["n"])
    return [{"texto": g["texto"], "n": g["n"], "t": g["t"], "rotulo": fmt_tempo(g["t"])} for g in grupos[:k] if g["n"] >= 2] or \
           [{"texto": g["texto"], "n": g["n"], "t": g["t"], "rotulo": fmt_tempo(g["t"])} for g in grupos[:3]]


CANAL_NOMES = {"caze", "cazé", "cazetv", "cazétv", "casimiro", "narrador", "chat", "live", "youtube", "estudio", "estúdio", "comentarista"}


def bordoes(msgs, k=8):
    """Frases curtas repetidas por muita gente diferente (memes, gritos, apelidos)."""
    por, autores, prim, ex = collections.Counter(), collections.defaultdict(set), {}, {}
    for m in msgs:
        tx = m["texto"].strip()
        if not (3 <= len(tx) <= 45):
            continue
        key = " ".join(_toks(tx)[:5])
        if not key or (len(key) < 4):
            continue
        por[key] += 1
        autores[key].add(m.get("a") or por[key])
        prim.setdefault(key, m["t"])
        ex.setdefault(key, tx[:60])
    out = [{"frase": ex[x], "n": por[x], "pessoas": len(autores[x]), "t": prim[x], "rotulo": fmt_tempo(prim[x]),
            "humor": bool(REACOES["humor"][1].search(ex[x]))}
           for x in por if por[x] >= 5]
    return sorted(out, key=lambda b: -b["pessoas"])[:k]


def radar(msgs, de=None, ate=None, nomes_jogo=(), comunidade=None, narracao=None, video_id=None):
    todas = sorted(msgs, key=lambda m: m["t"])
    if de is not None:
        todas = [m for m in todas if m["t"] >= de]
    if ate is not None:
        todas = [m for m in todas if m["t"] < ate]
    if not todas:
        return {"vazio": True, "n": 0}
    limpas, n_spam, n_flood = limpar_msgs(todas)
    N = len(limpas) or 1
    t0, t1 = limpas[0]["t"] if limpas else todas[0]["t"], (limpas or todas)[-1]["t"]
    # ---- ESCUTAR: termômetro ----
    pmin = collections.Counter(m["t"] // 60 for m in limpas)
    mins = list(range(t0 // 60, t1 // 60 + 1))
    serie = [pmin.get(i, 0) for i in mins]
    normal = statistics.median(serie[:-1] or serie) or 1
    agora = serie[-2] if len(serie) >= 2 else serie[-1]  # último minuto completo
    alertas = [{"t": i * 60, "rotulo": fmt_tempo(i * 60), "msgs": v, "x": round(v / normal, 1),
                "exemplos": [m["texto"][:120] for m in limpas if m["t"] // 60 == i][:4]}
               for i, v in zip(mins, serie) if v >= 2 * normal and v >= 10]
    alertas = sorted(alertas, key=lambda a: -a["x"])[:10]
    # ---- INTERPRETAR ----
    nomes_l = sorted({n for n in nomes_jogo if len(n) >= 3 and n not in CANAL_NOMES and not any(rx.search(n) for _, rx in TEMAS_RADAR)})[:40]
    rx_nome = {n: re.compile(r"\b" + re.escape(n) + r"\b", re.I) for n in nomes_l}
    cont_t, cont_n = collections.Counter(), collections.Counter()
    pos_n = collections.Counter()
    com_tema = 0
    for m in limpas:
        tx = m["texto"]
        k = normaliza(tx)
        hit = False
        for nome, rx in TEMAS_RADAR:
            if rx.search(tx):
                cont_t[nome] += 1
                hit = True
        for nm, rx in rx_nome.items():
            if rx.search(k):
                cont_n[nm] += 1
                hit = True
                if (REACOES["entusiasmo"][1].search(tx) or POS.search(tx)) and not NEG.search(tx) and not PRODUCAO.search(tx):
                    pos_n[nm] += 1
        com_tema += hit
    ranking = [{"nome": n, "n": v, "pct": round(100 * v / N, 1), "tipo": "assunto"} for n, v in cont_t.most_common()]
    ranking += [{"nome": n.title(), "n": v, "pct": round(100 * v / N, 1), "tipo": "atleta/time"} for n, v in cont_n.most_common(8) if v >= 3]
    ranking.sort(key=lambda r: -r["n"])
    # temas em ascensão: últimos 5 min x 5 min anteriores
    fim = t1
    rec = [m for m in limpas if m["t"] > fim - 300]
    ant = [m for m in limpas if fim - 600 < m["t"] <= fim - 300]
    def conta(ms):
        c = collections.Counter()
        for m in ms:
            tx, k = m["texto"], normaliza(m["texto"])
            for nome, rx in TEMAS_RADAR:
                if rx.search(tx):
                    c[nome] += 1
            for nm, rx in rx_nome.items():
                if rx.search(k):
                    c[nm.title()] += 1
            for w in set(_toks(tx)):
                if w not in CANAL_NOMES and w not in rx_nome and not any(rx.search(w) for _, rx in TEMAS_RADAR):
                    c["“" + w + "”"] += 1
        return c
    asc = []
    if rec and ant:
        cr, ca = conta(rec), conta(ant)
        for x, v in cr.items():
            if v >= 5:
                antes = ca.get(x, 0)
                cres = (v - antes) / max(antes, 1)
                if cres >= 0.5 and v - antes >= 4:
                    exs = [m["texto"][:120] for m in rec if (x.strip("“”") in m["texto"].lower()) or any(
                        nm == x and rx.search(m["texto"]) for nm, rx in TEMAS_RADAR)][:2]
                    asc.append({"tema": x, "agora": v, "antes": antes, "cresc": round(100 * cres), "exemplos": exs})
        asc.sort(key=lambda a: (-(a["agora"] - a["antes"]), -a["cresc"]))
        # tira palavra solta que já está dentro de um tema maior
        temas_a = [a for a in asc if not a["tema"].startswith("“")]
        def coberta(w):  # palavra que só sobe porque está dentro de um assunto já contado
            ms = [m for m in rec if w in m["texto"].lower()]
            return ms and sum(1 for m in ms if any(rx.search(m["texto"]) for _, rx in TEMAS_RADAR)
                              or any(rx.search(normaliza(m["texto"])) for rx in rx_nome.values())) / len(ms) >= 0.6
        palav_a = [a for a in asc if a["tema"].startswith("“") and not coberta(a["tema"].strip("“”"))][:2]
        asc = (temas_a + palav_a)[:6]
    # nuvem
    nuvem_c, quem_c = collections.Counter(), collections.defaultdict(set)
    for m in limpas:
        for w in set(_toks(m["texto"])):
            nuvem_c[w] += 1
    nuvem = [{"p": w, "n": v} for w, v in nuvem_c.most_common(45) if v >= 3]
    # reações por minuto
    reac_tot = collections.Counter()
    reac_min = {k: collections.Counter() for k in REACOES}
    for m in limpas:
        for k, (_, rx) in REACOES.items():
            if rx.search(m["texto"]):
                reac_tot[k] += 1
                reac_min[k][m["t"] // 60] += 1
    reacoes = {"total": {REACOES[k][0]: reac_tot[k] for k in REACOES}, "pct": {REACOES[k][0]: round(100 * reac_tot[k] / N, 1) for k in REACOES},
               "inicio": mins[0] * 60, "por_minuto": {REACOES[k][0]: [reac_min[k].get(i, 0) for i in mins] for k in REACOES}}
    picos_reac = []
    for k in REACOES:
        for i in mins:
            v = reac_min[k].get(i, 0)
            if v >= 8 and v >= 0.4 * max(pmin.get(i, 1), 1):
                picos_reac.append({"reacao": REACOES[k][0], "t": i * 60, "rotulo": fmt_tempo(i * 60), "n": v,
                                   "pct": round(100 * v / max(pmin.get(i, 1), 1))})
    picos_reac.sort(key=lambda p: -p["n"])
    perguntas = grupos_perguntas(limpas)
    bords_todos = bordoes(limpas, 40)
    bords = bords_todos[:8]
    # ---- ATIVAR: quadros ----
    pico_i = max(range(len(serie)), key=lambda i: serie[i])
    pico_t = mins[pico_i] * 60
    craque = None
    if pos_n:
        nm, v = pos_n.most_common(1)[0]
        craque = {"nome": nm.title(), "positivas": v, "mencoes": cont_n[nm],
                  "criterio": "mais mensagens com elogio ou entusiasmo citando o nome (sem palavra negativa na mesma mensagem)"}
    b_pal = next((b for b in bords_todos if "?" not in b["frase"]), None)
    palavra = (b_pal["frase"] if b_pal else (nuvem[0]["p"] if nuvem else None))
    enquete = None
    debate = next((r for r in ranking if r["nome"] in ("Arbitragem e VAR", "Substituições e técnico", "Resultado e palpites") and r["n"] >= 5), None)
    if debate:
        enquete = {"Arbitragem e VAR": "A arbitragem acertou no lance mais polêmico? Sim / Não",
                   "Substituições e técnico": "Precisa mexer no time para o 2º tempo? Sim / Não",
                   "Resultado e palpites": "Qual vai ser o placar final? (3 opções com os palpites mais citados)"}[debate["nome"]]
    enquetes_feitas = (comunidade or {}).get("enquetes") or 0
    quadros = {
        "radar": {"titulo": "Radar da Torcida", "itens": [r for r in ranking if r["nome"] != "Humor e memes"][:5]},
        "quer_saber": {"titulo": "A torcida quer saber", "itens": perguntas[:3]},
        "craque": {"titulo": "Craque da Arquibancada", **(craque or {})},
        "parou": {"titulo": "O momento que parou o chat", "t": pico_t, "rotulo": fmt_tempo(pico_t), "msgs": serie[pico_i],
                  "x": round(serie[pico_i] / normal, 1), "exemplos": [m["texto"][:120] for m in limpas if m["t"] // 60 == mins[pico_i]][:4]},
        "palavra": {"titulo": "A palavra do jogo", "palavra": palavra,
                    "n": (b_pal["pessoas"] if b_pal else (nuvem[0]["n"] if nuvem else 0)), "criterio": "a frase curta repetida pelo maior número de pessoas diferentes"},
        "decidiu": {"titulo": "O chat decidiu", "enquetes_no_chat": enquetes_feitas, "sugestao": enquete,
                    "nota": "O YouTube não deixa criar enquete pela API: a produção cria no chat; o site sugere a pergunta e conta as enquetes que apareceram."},
    }
    # ---- ATIVAR: do chat para as redes (tabela do tópico 04, com evidência) ----
    social = []
    alto = {i for i, v in zip(mins, serie) if v >= 1.5 * normal}
    evs, ult = [], -99
    for e in eventos_do_chat(limpas, t0):
        if e["t"] // 60 in alto and e["t"] - ult > 180:  # só lance com o chat acima do normal; junta pênalti+VAR do mesmo lance
            evs.append(e)
            ult = e["t"]
    narr_ev = {x["t"] // 60 for x in (narracao or []) if x.get("eventos")}
    for e in evs[:6]:
        acao = "Priorizar corte para Reels, TikTok e Shorts"
        if e["evento"] in ("DEFESA",):
            sinal = f"Pico depois de uma defesa ({e['rotulo']})"
        else:
            sinal = f"Pico depois de {e['evento'].lower()} ({e['rotulo']})"
        social.append({"sinal": sinal, "acao": acao, "formato": "Corte vertical 15–30 s", "t": e["t"],
                       "evidencia": f"{e['n']} mensagens no minuto ({e['pct']}% do chat). Ex.: “{e['exemplo'][:80]}”"})
    if not evs and alertas:
        a = alertas[0]
        social.append({"sinal": f"Maior pico do chat ({a['rotulo']})", "acao": "Conferir o lance e priorizar corte", "formato": "Corte vertical 15–30 s",
                       "t": a["t"], "evidencia": f"{a['msgs']} mensagens no minuto, {br_num(a['x'])}x o normal"})
    for r in ranking:
        if r["tipo"] == "atleta/time" and r["pct"] >= 3:
            social.append({"sinal": f"{r['nome']} muito mencionada(o)", "acao": "Post sobre atuação, trajetória ou curiosidades",
                           "formato": "Carrossel / feed", "evidencia": f"{n_br(r['n'])} mensagens ({br_num(r['pct'])}% do chat)"})
            break
    arb = next((r for r in ranking if r["nome"] == "Arbitragem e VAR"), None)
    if arb and arb["pct"] >= 3:
        social.append({"sinal": "Debate sobre arbitragem", "acao": "Enquete nos Stories ou conteúdo de discussão", "formato": "Stories com enquete",
                       "evidencia": f"{n_br(arb['n'])} mensagens ({br_num(arb['pct'])}% do chat)"})
    graca = next((b for b in bords_todos if b["humor"]), next((b for b in bords_todos if "?" not in b["frase"]), None))
    if graca:
        social.append({"sinal": f"Expressão repetida: “{graca['frase']}”", "acao": "Meme, repost autorizado ou conteúdo de identificação",
                       "formato": "Meme / post estático", "t": graca["t"], "evidencia": f"{graca['pessoas']} pessoas diferentes escreveram"})
    duv = next((r for r in ranking if r["nome"] == "Dúvidas sobre regras"), None)
    if duv and duv["n"] >= 3:
        social.append({"sinal": "Dúvida sobre regra", "acao": "Conteúdo explicativo curto", "formato": "Vídeo curto ou card no feed",
                       "evidencia": f"{n_br(duv['n'])} mensagens com dúvida de regra" + (f". Ex.: “{perguntas[0]['texto'][:70]}”" if perguntas else "")})
    junto = [a for a in alertas if a["t"] // 60 in narr_ev or (a["t"] // 60 - 1) in narr_ev]
    if junto:
        social.append({"sinal": f"Fala do narrador com repercussão ({junto[0]['rotulo']})", "acao": "Priorizar corte e distribuição",
                       "formato": "Corte com o áudio da narração", "t": junto[0]["t"], "evidencia": f"narração marcou lance e o chat foi a {br_num(junto[0]['x'])}x o normal"})
    elif not narracao:
        social.append({"sinal": "Fala do narrador com repercussão", "acao": "Ligue “🎧 Ouvir a narração” para o site cruzar a fala com o pico do chat",
                       "formato": "—", "evidencia": "sem narração transcrita nesta captura", "falta": True})
    if picos_reac:
        p = picos_reac[0]
        social.append({"sinal": f"Reação coletiva de {p['reacao'].lower()} ({p['rotulo']})", "acao": "Conteúdo de engajamento e identificação com a torcida",
                       "formato": "Reels com reações do chat", "t": p["t"], "evidencia": f"{p['pct']}% das mensagens do minuto ({p['n']})"})
    # dica para o apresentador quando algo está subindo
    sugestoes = []
    for a in asc[:3]:
        tema = a["tema"].strip("“”")
        eh_tema = any(tema == nm for nm, _ in TEMAS_RADAR)
        sugestoes.append(f"Um dos assuntos que mais cresceram aqui no chat nos últimos minutos é {tema.lower() if eh_tema else (tema if a['tema'][0] != '“' else 'o “' + tema + '”')}"
                         f" (de {a['antes']} para {a['agora']} mensagens). O que vocês acham?")
    return {"n": len(todas), "n_limpas": len(limpas), "spam": n_spam, "flood": n_flood, "de": t0, "ate": t1,
            "rotulo_janela": f"{fmt_tempo(t0)} a {fmt_tempo(t1)}", "video_id": video_id,
            "termometro": {"agora": agora, "normal": round(normal, 1), "x": round(agora / normal, 1), "minuto": fmt_tempo(mins[-2] * 60 if len(mins) >= 2 else mins[-1] * 60),
                           "serie": serie[-60:], "serie_inicio": mins[-60:][0] * 60 if mins else 0, "alerta": agora >= 2 * normal and agora >= 10},
            "alertas": alertas, "ranking": ranking[:14], "com_tema_pct": round(100 * com_tema / N), "ascensao": asc, "nuvem": nuvem,
            "reacoes": reacoes, "picos_reacao": picos_reac[:6], "perguntas": perguntas, "bordoes": bords, "quadros": quadros,
            "social": social, "sugestoes_apresentador": sugestoes, "moderacao": possiveis_spams(todas)}


FASES = [("pre", "Pré-jogo", None, "comecou"), ("t1", "1º tempo", "comecou", "intervalo"), ("int", "Intervalo", "intervalo", "segundo"),
         ("t2", "2º tempo", "segundo", "fim"), ("pos", "Pós-jogo", "fim", None)]


def janela_fase(marcos, fase):
    for k, _, a, b in FASES:
        if k == fase:
            de = marcos.get(a) if a else None
            ate = marcos.get(b) if b else None
            if a and de is None:
                return None
            return de, ate
    return None


def nomes_gritados(msgs):
    """Nomes que o chat grita em MAIÚSCULAS (ex.: 'GOL DO SOSA'): o detector normal ignora tudo maiúsculo."""
    cont = collections.Counter()
    for m in msgs:
        for w in re.findall(r"\b[A-ZÀ-Ý]{4,}\b", m["texto"]):
            lw = re.sub(r"(.)\1{2,}", r"\1", w.lower())
            if lw in LIMPA_NUVEM or lw in CANAL_NOMES or any(rx.search(lw) for _, rx in TEMAS_RADAR) or any(rx.search(lw) for _, rx in REACOES.values()):
                continue
            cont[lw] += 1
    lim = max(10, len(msgs) // 300)
    return {w for w, v in cont.most_common(10) if v >= lim}


def radar_de_captura(c, janela="tudo"):
    msgs = c.get("msgs") or []
    marcos = c.get("marcos") or {}
    de = ate = None
    if janela == "10min" and msgs:
        de = max(m["t"] for m in msgs) - 600
    elif janela in {f[0] for f in FASES}:
        jf = janela_fase(marcos, janela)
        if not jf:
            return {"vazio": True, "n": 0, "aviso": "Marque no botão quando essa fase começou para ver o recorte."}
        de, ate = jf
    nj = nomes_do_jogo({"titulo": c.get("titulo"), "nomes": nomes([{"texto": m["texto"], "likes": 0} for m in msgs[-5000:]])}) if msgs else set()
    nj |= nomes_gritados(msgs[-8000:])
    r = radar(msgs, de, ate, nj, c.get("comunidade"), c.get("narracao"), None if c.get("demo") else id_do_video(c.get("link", "")))
    r["janela"], r["marcos"] = janela, {k: {"t": v, "rotulo": fmt_tempo(v)} for k, v in marcos.items()}
    return r


def prompt_briefing(r, tipo, amostra, titulo):
    nomes_tipo = {"agora": "AGORA (últimos minutos)", "intervalo": "INTERVALO (resumo do 1º tempo)", "pos": "PÓS-JOGO", "pre": "PRÉ-JOGO"}
    rk = "; ".join(f"{x['nome']} {br_num(x['pct'])}%" for x in r.get("ranking", [])[:8])
    asc = "; ".join(f"{a['tema']} +{a['cresc']}% ({a['antes']}→{a['agora']})" for a in r.get("ascensao", [])) or "nada subindo forte"
    al = "; ".join(f"{a['rotulo']} {a['msgs']} msgs ({br_num(a['x'])}x)" for a in r.get("alertas", [])[:5]) or "sem picos"
    pg = "; ".join(f"“{p['texto']}” x{p['n']}" for p in r.get("perguntas", [])[:5]) or "nenhuma"
    bd = "; ".join(f"“{b['frase']}” ({b['pessoas']} pessoas)" for b in r.get("bordoes", [])[:5]) or "nenhum"
    rc = "; ".join(f"{k} {v}%" for k, v in (r.get("reacoes") or {}).get("pct", {}).items())
    return f"""Você é analista de audiência da produção de uma transmissão esportiva ao vivo da CazéTV no YouTube.
Gere um MINI BRIEFING {nomes_tipo.get(tipo, tipo)} para a equipe, com base SÓ nos dados abaixo (contados pelo código no chat).
Live: {titulo}
Janela analisada: {r.get('rotulo_janela')} da live · {n_br(r.get('n_limpas', 0))} mensagens (sem spam/flood)
Ranking de assuntos (% das mensagens; uma mensagem pode ter mais de um assunto): {rk}
Em ascensão (últimos 5 min x 5 anteriores): {asc}
Picos do chat: {al}
Perguntas recorrentes: {pg}
Bordões/memes: {bd}
Reações: {rc}
Amostra de mensagens (anônimas):
{chr(10).join('- ' + t for t in amostra)}

Regras: o chat é a audiência ATIVA, não todos os espectadores; não invente lances que os dados não mostram; diga quando algo é incerto; seja direto, frases curtas, linguagem da CazéTV (próxima, sem formalidade); crítica a jogador não é crítica à transmissão; ignore ataques e discriminação (nunca sugira amplificá-los).
Responda SÓ com JSON:
{{"o_que_aconteceu":"2-3 frases","mobilizou":[{{"assunto":"...","evidencia":"número ou mensagem"}}],"transmissao":[{{"fala_apresentador":"frase pronta para o apresentador ler no ar","por_que":"..."}}],"social":[{{"acao":"...","formato":"Reels/TikTok/Shorts/Stories/feed","evidencia":"..."}}],"cuidado":"um risco ou ressalva, ou vazio"}}"""


def gerar_briefing(r, tipo, amostra, titulo):
    if r.get("vazio"):
        raise ValueError(r.get("aviso") or "Ainda não há mensagens nessa janela.")
    saida, erro = chamar_ia(prompt_briefing(r, tipo, amostra, titulo))
    if erro or not saida:
        raise ValueError(erro or "A IA não respondeu.")
    try:
        b = json.loads(saida[saida.index("{"):saida.rindex("}") + 1])
    except Exception:
        raise ValueError("A IA respondeu num formato inesperado. Tente de novo.")
    return {"tipo": tipo, "janela": r.get("rotulo_janela"), "de": r.get("de"), "ate": r.get("ate"), "criado_em": time.time(), **b}


def iniciar_captura(link, titulo, manual, cid=None, anterior=None):
    cid = cid or "cap_" + uuid.uuid4().hex[:10]
    c = anterior or {"id": cid, "status": "capturando", "etapa": "Conectando ao chat...", "link": link, "titulo": titulo,
                     "manual": manual, "criado_em": time.time(), "n": 0, "minutos": 0, "unidades": 0,
                     "orcamento": LIVE_ORCAMENTO, "msgs": [], "por_minuto": {}, "ultimas": [],
                     "demo": link.strip().lower() in ("demo-live", "demo-aovivo")}
    for k, v in {"n": 0, "minutos": 0, "unidades": 0, "orcamento": LIVE_ORCAMENTO, "msgs": [], "por_minuto": {}, "ultimas": [],
                 "manual": manual or MANUAL_PADRAO, "titulo": titulo, "link": link, "criado_em": time.time()}.items():
        c.setdefault(k, v)  # capturas antigas salvas no banco podem não ter todos os campos
    c["parar"] = False
    c["cancelado"] = False
    CAPTURAS[cid] = c
    threading.Thread(target=capturar, args=(cid,), daemon=True).start()
    return c


def marcar_interrompidas():
    """Quando o servidor reinicia (ex.: a cada atualização no GitHub), NADA volta a rodar sozinho.
    Capturas que estavam rodando ficam como 'interrompida' e só continuam se a pessoa clicar em Continuar."""
    try:
        for c in capturas_salvas():
            if c.get("status") in ("capturando", "analisando") and c["id"] not in CAPTURAS:
                c.update(status="interrompida", parar=True,
                         etapa="O servidor reiniciou e esta captura parou. Se a live ainda estiver no ar, clique em Continuar.")
                c["msgs"] = c.get("msgs") or []
                CAPTURAS[c["id"]] = c
                guardar_captura(c)
    except Exception:
        pass


@app.on_event("startup")
def ao_iniciar():
    threading.Thread(target=marcar_interrompidas, daemon=True).start()


# ---------------- rotas ----------------
class Pedido(BaseModel):
    link: str
    titulo: str = ""
    manual: str = ""
    categoria: str = "auto"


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


VERSAO = 9  # sobe quando a análise ganha blocos novos; análises antigas são completadas ao abrir o histórico


def completar(x):
    """Atualiza uma análise antiga com tudo o que dá para recalcular do que ficou salvo (sem gastar cota nem IA)."""
    if x.get("versao", 0) >= VERSAO or "momentos" not in x:
        return x, False
    ia = x.get("ia") or {}
    chat = x.get("fonte") == "chat"
    x.setdefault("fonte", "comentarios")
    notas = []
    try:
        if chat:  # mensagens antigas sem horário: acha o minuto em que cada uma aparece nas mensagens guardadas do gráfico
            passo0, off0 = x.get("passo") or 60, x.get("offset", 0)
            onde = {}
            for i, txs in (x.get("textos_por_barra") or {}).items():
                for t in txs:
                    k, tt = normaliza(t), off0 + int(i) * passo0
                    onde[k] = min(onde.get(k, tt), tt)  # a primeira vez que a mensagem apareceu
            for m in x.get("momentos", []):
                for a in m.get("amostra", []):
                    onde.setdefault(normaliza(a["texto"]), m["inicio"])
            for g in x.get("sinais", []):
                for e in g.get("exemplos", []):
                    if e.get("t") is None and normaliza(e["texto"]) in onde:
                        e["t"], e["aprox"] = onde[normaliza(e["texto"])], True
        x["candidatos"] = candidatos_corte(x)
        if not x.get("pauta"):
            x["pauta"] = montar_pauta(x, ia)
        passo, off = x.get("passo") or 60, x.get("offset", 0)
        if not x.get("textos_por_barra"):  # mensagens guardadas nos picos viram o conteúdo clicável do gráfico
            tb = {}
            for m in x["momentos"]:
                i = int((m["inicio"] - off) // passo)
                tb[str(i)] = [a["texto"] for a in m.get("amostra", [])][:25]
            x["textos_por_barra"] = tb
        if chat and "picos10" not in x and x.get("linha"):
            linha, tb = x["linha"], x["textos_por_barra"]
            def sep(ordem):
                out = []
                for i in ordem:
                    if all(abs(i - j) >= 3 for j in out):
                        out.append(i)
                    if len(out) == 10:
                        break
                return out
            it = lambda i: {"i": i, "t": off + i * passo, "rotulo": fmt_tempo(off + i * passo), "msgs": linha[i], "exemplos": tb.get(str(i), [])[:3]}
            n = len(linha)
            x["picos10"] = [it(i) for i in sep(sorted(range(n), key=lambda i: -linha[i]))]
            meio = [i for i in range(2, n - 2) if linha[i] > 0] or list(range(n))
            x["vales10"] = [it(i) for i in sep(sorted(meio, key=lambda i: linha[i]))]
        if x.get("sobre_live") and x["sobre_live"].get("filtro") != 2:
            x["sobre_live"] = filtrar_sobre_live(x["sobre_live"], nomes_do_jogo(x))
            notas.append("elogios e críticas refeitos: agora só contam os que falam da transmissão (crítica a jogador ou ao jogo saiu da conta)")
        if "sobre_live" not in x:
            textos = [t["texto"] for t in x.get("top_comentarios", [])] + [a["texto"] for m in x["momentos"] for a in m.get("amostra", [])]
            textos += [e["texto"] for g in x.get("sinais", []) for e in g.get("exemplos", [])]
            x["sobre_live_cand"] = falas_sobre_live(textos)
            x["sobre_live"] = montar_sobre_live(x, ia)
            x.pop("sobre_live_cand", None)
            notas.append("comentários bons e ruins classificados só por palavras, numa amostra menor (a análise antiga não guardou todas as mensagens)")
        x.setdefault("temas_video", [])
        if not x["temas_video"]:
            notas.append("os 20 temas de vídeo precisam de uma nova leitura da IA")
        if chat and not x.get("audiencia"):
            x["audiencia"] = {}
            notas.append("sem audiência, curtidas e saídas de público: na época o site ainda não media isso")
        x["nota"] = nota_engajamento(x, ia)
        if chat and x.get("serie") and "fim_jogo" not in x:
            x["fim_jogo"] = fim_do_jogo(x["serie"], x.get("marcos"), x.get("narracao"), None)
            aud_old = x.get("audiencia") or {}
            x["audiencia"] = {**aud_old, **resumo_audiencia(x["serie"], x["fim_jogo"])}
            if x["fim_jogo"]:
                notas.append(f"fim do jogo detectado aos {x['fim_jogo']['rotulo']}: a queda de público depois disso saiu da nota")
        if chat and not x.get("radar"):
            off_, passo_ = x.get("offset", 0), 60
            ms = [{"t": off_ + int(i) * passo_ + 30, "texto": t} for i, txs in (x.get("textos_por_barra") or {}).items() for t in txs]
            if ms:
                x["radar"] = radar(ms, None, None, nomes_do_jogo(x), x.get("comunidade"), x.get("narracao"), (x.get("video") or {}).get("id"))
                x["radar"]["aprox"] = True
                x["amostra_briefing"] = [m["texto"] for m in ms[:150]]
                notas.append("Radar da Torcida montado com a amostra de mensagens que a análise antiga guardou (até 25 por minuto), então os números são aproximados")
        if chat:
            x["avaliacao"] = avaliar_live(x, ia, x.get("categoria", "auto"))
            x["comparacao"] = comparar_lives(x)
            if not ((ia or {}).get("avaliacao")):
                notas.append("a parte qualitativa da avaliação (40%) precisa de uma nova leitura da IA; a nota mostrada usa só os números")
    except Exception as e:
        notas.append(f"parte da atualização falhou ({type(e).__name__})")
    x["atualizada"] = notas
    x["versao"] = VERSAO
    return x, True


@app.get("/api/historico")
def api_historico():
    lista = []
    for x in listar():
        if "momentos" not in x:
            continue
        x, mudou = completar(x)
        if mudou:
            try:
                salvar(x)
            except Exception:
                pass
        lista.append({k: x.get(k) for k in ("id", "criado_em", "titulo", "link", "total", "demo", "fonte")} |
                     {"n_momentos": len(x["momentos"]), "com_ia": bool(x.get("ia")),
                      "nota": (x.get("nota") or {}).get("nota"), "versao_nova": not x.get("atualizada"),
                      "taxa_engajamento": (x.get("metricas") or {}).get("taxa_engajamento")})
    return lista


@app.get("/api/historico/{aid}")
def api_item(aid: str):
    x = pegar(aid)
    if not x:
        raise HTTPException(404, "Análise não encontrada.")
    x, mudou = completar(x)
    if mudou:
        try:
            salvar(x)
        except Exception:
            pass
    return x


@app.delete("/api/historico/{aid}")
def api_apagar(aid: str):
    apagar(aid)
    return {"ok": True}


@app.get("/api/live/{cid}/radar")
def api_radar(cid: str, janela: str = "tudo"):
    c = CAPTURAS.get(cid)
    if not c:
        raise HTTPException(404, "Captura não encontrada.")
    return radar_de_captura(c, janela)


class Marco(BaseModel):
    marco: str


@app.post("/api/live/{cid}/marcar")
def api_marcar(cid: str, p: Marco):
    c = CAPTURAS.get(cid)
    if not c or p.marco not in ("comecou", "intervalo", "segundo", "fim", "limpar"):
        raise HTTPException(404, "Captura ou marcador inválido.")
    if p.marco == "limpar":
        c["marcos"] = {}
    else:
        agora = max([m["t"] for m in c.get("msgs") or []] or [0])
        if c.get("inicio_live") and not c.get("demo"):
            agora = max(agora, int(time.time() - c["inicio_live"]))
        c.setdefault("marcos", {})[p.marco] = agora
    guardar_captura(c)
    return {k: {"t": v, "rotulo": fmt_tempo(v)} for k, v in (c.get("marcos") or {}).items()}


class PedidoBriefing(BaseModel):
    tipo: str = "agora"


def _janela_briefing(tipo):
    return {"agora": "10min", "intervalo": "t1", "pos": "tudo", "pre": "pre"}.get(tipo, "10min")


@app.post("/api/live/{cid}/briefing")
def api_briefing(cid: str, p: PedidoBriefing):
    c = CAPTURAS.get(cid)
    if not c:
        raise HTTPException(404, "Captura não encontrada.")
    if time.time() - c.get("ultimo_briefing", 0) < 20:
        raise HTTPException(429, "Espere alguns segundos entre um briefing e outro.")
    c["ultimo_briefing"] = time.time()
    r = radar_de_captura(c, _janela_briefing(p.tipo))
    if r.get("vazio") and p.tipo == "intervalo":
        r = radar_de_captura(c, "tudo")  # sem marcador: usa tudo que foi capturado
    ms = [m for m in c.get("msgs") or [] if r.get("de") is not None and r["de"] <= m["t"] <= r["ate"]]
    amostra = [m["texto"][:140] for m in random.Random(len(ms)).sample(ms, min(80, len(ms)))] if ms else []
    try:
        b = gerar_briefing(r, p.tipo, amostra, c.get("titulo", ""))
    except ValueError as e:
        raise HTTPException(400, str(e))
    c.setdefault("briefings", []).append(b)
    guardar_captura(c)
    return c["briefings"]


@app.post("/api/historico/{hid}/briefing")
def api_briefing_hist(hid: str, p: PedidoBriefing):
    x = pegar(hid)
    if not x or not x.get("radar") or x["radar"].get("vazio"):
        raise HTTPException(400, "Esta análise não tem dados do Radar.")
    r = x["radar"] if p.tipo != "intervalo" else (x.get("radar_fases") or {}).get("t1") or x["radar"]
    try:
        b = gerar_briefing(r, p.tipo, (x.get("amostra_briefing") or [])[:80], x.get("titulo", ""))
    except ValueError as e:
        raise HTTPException(400, str(e))
    x.setdefault("briefings", []).append(b)
    salvar(x)
    return x["briefings"]


@app.post("/api/live/iniciar")
def api_live_iniciar(p: Pedido):
    link = p.link.strip()
    if not link:
        raise HTTPException(400, "Cole o link da live.")
    if link.lower() not in ("demo-live", "demo-aovivo"):
        if not YT_KEY:
            raise HTTPException(400, "Falta configurar a chave da API do YouTube (YOUTUBE_API_KEY) no servidor.")
        try:
            vid = id_do_video(link)
        except ValueError as e:
            raise HTTPException(400, str(e))
        for c in CAPTURAS.values():
            if c["status"] == "capturando" and not c.get("demo") and id_do_video(c["link"]) == vid:
                return estado_publico(c)
    c = iniciar_captura(link, p.titulo.strip(), p.manual.strip() or MANUAL_PADRAO)
    c["categoria"] = p.categoria if p.categoria in CATEGORIAS else "auto"
    return estado_publico(c)


@app.get("/api/live")
def api_live_lista():
    return [estado_publico(c) for c in sorted(CAPTURAS.values(), key=lambda c: -c["criado_em"])
            if c["status"] != "cancelada"][:10]


@app.get("/api/live/{cid}")
def api_live_estado(cid: str):
    if cid not in CAPTURAS:
        raise HTTPException(404, "Captura não encontrada.")
    return estado_publico(CAPTURAS[cid])


@app.post("/api/live/{cid}/parar")
def api_live_parar(cid: str):
    if cid not in CAPTURAS:
        raise HTTPException(404, "Captura não encontrada.")
    CAPTURAS[cid]["parar"] = True
    CAPTURAS[cid]["etapa"] = "Parando e analisando o que foi capturado..."
    return estado_publico(CAPTURAS[cid])


class Fala(BaseModel):
    inicio_ms: float
    dur: float = 30
    texto: str


@app.post("/api/live/{cid}/narracao")
def api_live_narracao(cid: str, f: Fala):
    """Recebe o TEXTO transcrito no navegador do usuário (o áudio nunca vem para o servidor)."""
    c = CAPTURAS.get(cid)
    if not c or c["status"] != "capturando":
        raise HTTPException(404, "Não há captura ativa com esse código.")
    texto = re.sub(r"\s+", " ", f.texto).strip()[:1500]
    if len(texto) < 4 or ALUCINACOES.search(texto):
        return {"ok": False}
    ini = c.get("inicio_live") or time.time()
    t = max(0, round(f.inicio_ms / 1000 - ini))
    item = {"t": t, "rotulo": fmt_tempo(t), "texto": texto, "eventos": eventos_na_fala(texto)}
    c.setdefault("narracao", []).append(item)
    return {"ok": True, "item": item}


@app.post("/api/live/{cid}/cancelar")
def api_live_cancelar(cid: str):
    c = CAPTURAS.get(cid)
    if not c:
        raise HTTPException(404, "Captura não encontrada.")
    if c["status"] == "capturando":
        c.update(parar=True, cancelado=True, etapa="Cancelando...")
    else:
        c.update(status="cancelada", etapa="Captura descartada.", msgs=[])
        guardar_captura(c)
    return estado_publico(c)


@app.post("/api/live/{cid}/continuar")
def api_live_continuar(cid: str):
    c = CAPTURAS.get(cid)
    if not c:
        raise HTTPException(404, "Captura não encontrada.")
    if c["status"] != "interrompida":
        return estado_publico(c)
    c.update(status="capturando", etapa="Continuando a captura...", cancelado=False)
    return estado_publico(iniciar_captura(c["link"], c["titulo"], c.get("manual") or MANUAL_PADRAO, c["id"], c))


@app.get("/api/ping")
def api_ping():
    """Para um serviço grátis de 'ping' (ex.: cron-job.org) manter o servidor acordado durante a live."""
    return {"ok": True, "capturando": sum(1 for c in CAPTURAS.values() if c["status"] == "capturando")}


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
