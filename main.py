"""
FinPulse Backend — API BRVM automatique
Scrape sikafinance.com chaque jour à 16h30 (après clôture BRVM)
Hébergement gratuit : Render.com ou Railway.app
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import httpx
from bs4 import BeautifulSoup
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import json, os, re
from datetime import datetime, date
import pytz
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("finpulse")

app = FastAPI(title="FinPulse API", version="1.0")

# ─── CORS : autorise TOUTES les origines (site statique Netlify/Vercel)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ─── Fichier de cache local (persiste entre les requêtes)
CACHE_FILE = "brvm_cache.json"
ABIDJAN_TZ = pytz.timezone("Africa/Abidjan")

# ─── Données de fallback (dernière séance connue)
FALLBACK_DATA = {
    "date": "2026-03-10",
    "source": "sikafinance.com (fallback)",
    "indices": [
        {"name": "BRVM Composite", "value": 414.49, "change": -0.47},
        {"name": "BRVM 30",        "value": 193.18, "change": -0.48},
        {"name": "BRVM Prestige",  "value": 161.73, "change": -0.63},
    ],
    "stocks": [
        {"sym":"SDSC","name":"Africa Global Logistics","sect":"Transport","open":2100,"high":2100,"low":1980,"price":1980,"chg":-4.81,"vol":12125,"volXOF":24007500},
        {"sym":"BOAB","name":"Bank of Africa Bénin","sect":"Finance","open":8000,"high":8000,"low":7895,"price":7895,"chg":-1.31,"vol":8273,"volXOF":65315335},
        {"sym":"BOABF","name":"Bank of Africa Burkina","sect":"Finance","open":5200,"high":5200,"low":5005,"price":5005,"chg":-3.75,"vol":17348,"volXOF":86826740},
        {"sym":"BOAC","name":"Bank of Africa CI","sect":"Finance","open":9000,"high":9000,"low":8895,"price":8895,"chg":2.24,"vol":10661,"volXOF":94829595},
        {"sym":"BOAM","name":"Bank of Africa Mali","sect":"Finance","open":4705,"high":4730,"low":4705,"price":4730,"chg":0.53,"vol":4303,"volXOF":20353190},
        {"sym":"BOAN","name":"Bank of Africa Niger","sect":"Finance","open":2995,"high":2995,"low":2985,"price":2985,"chg":0.00,"vol":6640,"volXOF":19820400},
        {"sym":"BOAS","name":"Bank of Africa Sénégal","sect":"Finance","open":7000,"high":7000,"low":6995,"price":6995,"chg":-0.07,"vol":4129,"volXOF":28882355},
        {"sym":"BICB","name":"BICB Bénin","sect":"Finance","open":5205,"high":5205,"low":5175,"price":5175,"chg":-0.48,"vol":1597,"volXOF":8264475},
        {"sym":"BNBC","name":"Bernabé CI","sect":"Industrie","open":1600,"high":1630,"low":1600,"price":1630,"chg":1.88,"vol":1693,"volXOF":2759590},
        {"sym":"BICC","name":"BICICI","sect":"Finance","open":27630,"high":27630,"low":26055,"price":26055,"chg":1.36,"vol":1178,"volXOF":30692790},
        {"sym":"CFAC","name":"CFAO CI","sect":"Distribution","open":1775,"high":1775,"low":1775,"price":1775,"chg":0.00,"vol":2003,"volXOF":3555325},
        {"sym":"CIEC","name":"CIE CI","sect":"Energie","open":3300,"high":3300,"low":3250,"price":3250,"chg":-1.52,"vol":12005,"volXOF":39016250},
        {"sym":"CBIBF","name":"Coris Bank Intl BF","sect":"Finance","open":14000,"high":14000,"low":13625,"price":13625,"chg":-2.68,"vol":532,"volXOF":7248500},
        {"sym":"SEMC","name":"Crown Siem CI","sect":"Industrie","open":2130,"high":2130,"low":2010,"price":2010,"chg":-5.85,"vol":13502,"volXOF":27139020},
        {"sym":"ECOC","name":"Ecobank CI","sect":"Finance","open":16400,"high":16405,"low":16400,"price":16405,"chg":0.03,"vol":706,"volXOF":11581930},
        {"sym":"SIVC","name":"Erium CI","sect":"Industrie","open":2835,"high":2835,"low":2710,"price":2710,"chg":-4.41,"vol":2302,"volXOF":6238420},
        {"sym":"ETIT","name":"ETI TG (Ecobank Transnatl)","sect":"Finance","open":31,"high":32,"low":31,"price":32,"chg":0.00,"vol":1462181,"volXOF":46789792},
        {"sym":"FTSC","name":"Filtisac CI","sect":"Industrie","open":2450,"high":2450,"low":2425,"price":2425,"chg":0.62,"vol":3920,"volXOF":9506000},
        {"sym":"LNBB","name":"Loterie Nationale Bénin","sect":"Distribution","open":3900,"high":3900,"low":3900,"price":3900,"chg":0.00,"vol":1822,"volXOF":7105800},
        {"sym":"SVOC","name":"Movis CI","sect":"Transport","open":2395,"high":2395,"low":2395,"price":2395,"chg":0.00,"vol":0,"volXOF":0},
        {"sym":"NEIC","name":"NEI CEDA CI","sect":"Distribution","open":1330,"high":1400,"low":1330,"price":1400,"chg":-1.75,"vol":3308,"volXOF":4631200},
        {"sym":"NTLC","name":"Nestlé CI","sect":"Distribution","open":13000,"high":13000,"low":12995,"price":12995,"chg":-0.04,"vol":266,"volXOF":3456670},
        {"sym":"NSBC","name":"NSIA Banque CI","sect":"Finance","open":13995,"high":13995,"low":13900,"price":13900,"chg":-0.71,"vol":2699,"volXOF":37516100},
        {"sym":"ONTBF","name":"Onatel Burkina Faso","sect":"Télécom","open":2975,"high":3020,"low":2975,"price":3020,"chg":0.00,"vol":3725,"volXOF":11249500},
        {"sym":"ORGT","name":"Oragroup Togo","sect":"Finance","open":3855,"high":3855,"low":3815,"price":3815,"chg":1.06,"vol":4618,"volXOF":17617670},
        {"sym":"ORAC","name":"Orange CI","sect":"Télécom","open":15505,"high":15505,"low":15300,"price":15300,"chg":0.00,"vol":570,"volXOF":8721000},
        {"sym":"PALC","name":"Palm CI","sect":"Agriculture","open":9410,"high":9410,"low":9410,"price":9410,"chg":0.05,"vol":1687,"volXOF":15874670},
        {"sym":"SAFC","name":"SAFCA CI","sect":"Agriculture","open":6095,"high":6095,"low":5995,"price":5995,"chg":-1.72,"vol":5611,"volXOF":33637945},
        {"sym":"SPHC","name":"SAPH CI","sect":"Agriculture","open":8350,"high":8400,"low":8350,"price":8400,"chg":1.20,"vol":2972,"volXOF":24964800},
        {"sym":"ABJC","name":"Servair Abidjan CI","sect":"Transport","open":3360,"high":3395,"low":3360,"price":3395,"chg":-0.15,"vol":2957,"volXOF":10039015},
        {"sym":"STAC","name":"SETAO CI","sect":"Industrie","open":2350,"high":2350,"low":2350,"price":2350,"chg":7.31,"vol":6341,"volXOF":14901350},
        {"sym":"SGBC","name":"SGBCI","sect":"Finance","open":35000,"high":35000,"low":34000,"price":34000,"chg":-2.86,"vol":2569,"volXOF":87346000},
        {"sym":"CABC","name":"SICABLE CI","sect":"Industrie","open":2625,"high":2625,"low":2625,"price":2625,"chg":7.36,"vol":2825,"volXOF":10071125},
        {"sym":"SICC","name":"SICOR CI","sect":"Agriculture","open":7000,"high":7000,"low":7000,"price":7000,"chg":0.00,"vol":500,"volXOF":3500000},
        {"sym":"STBC","name":"SITAB CI","sect":"Industrie","open":18820,"high":18820,"low":17395,"price":17395,"chg":-7.50,"vol":1200,"volXOF":20874000},
        {"sym":"SMBC","name":"SMB CI","sect":"Industrie","open":9900,"high":9900,"low":9850,"price":9850,"chg":7.07,"vol":2800,"volXOF":27580000},
        {"sym":"SIBC","name":"SIB CI","sect":"Finance","open":11000,"high":11000,"low":10800,"price":10800,"chg":-1.82,"vol":3200,"volXOF":34560000},
        {"sym":"SDCC","name":"SODECI CI","sect":"Energie","open":9800,"high":9800,"low":9600,"price":9600,"chg":-2.04,"vol":1500,"volXOF":14400000},
        {"sym":"SOGC","name":"SOGB CI","sect":"Agriculture","open":8850,"high":8850,"low":8850,"price":8850,"chg":0.00,"vol":800,"volXOF":7080000},
        {"sym":"SOLC","name":"Solibra CI","sect":"Distribution","open":115000,"high":116000,"low":115000,"price":115000,"chg":0.87,"vol":150,"volXOF":17250000},
        {"sym":"SNTS","name":"Sonatel","sect":"Télécom","open":25400,"high":25600,"low":25200,"price":25400,"chg":-0.39,"vol":3200,"volXOF":81280000},
        {"sym":"SCRC","name":"Sucrivoire CI","sect":"Agriculture","open":1850,"high":1850,"low":1820,"price":1820,"chg":-1.62,"vol":4200,"volXOF":7644000},
        {"sym":"TTLC","name":"TotalEnergies CI","sect":"Energie","open":2900,"high":2900,"low":2850,"price":2850,"chg":-1.72,"vol":3800,"volXOF":10830000},
        {"sym":"TTLS","name":"TotalEnergies Sénégal","sect":"Energie","open":2800,"high":2800,"low":2750,"price":2750,"chg":-1.79,"vol":2100,"volXOF":5775000},
        {"sym":"TRAC","name":"Tractafric Motors CI","sect":"Transport","open":1950,"high":2080,"low":1950,"price":2080,"chg":6.67,"vol":4500,"volXOF":9360000},
        {"sym":"UNLC","name":"Unilever CI","sect":"Distribution","open":20000,"high":20000,"low":19500,"price":19500,"chg":-2.50,"vol":600,"volXOF":11700000},
        {"sym":"UNXC","name":"Uniwax CI","sect":"Industrie","open":2200,"high":2200,"low":2100,"price":2100,"chg":-4.55,"vol":1800,"volXOF":3780000},
        {"sym":"PRSC","name":"Vivo Energy CI","sect":"Energie","open":780,"high":780,"low":750,"price":750,"chg":-3.85,"vol":8500,"volXOF":6375000},
    ]
}

# ─── Cache en mémoire
cache = {}


def load_cache():
    """Charge le cache depuis le fichier JSON"""
    global cache
    if os.path.exists(CACHE_FILE):
        try:
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                cache = json.load(f)
                log.info(f"Cache chargé : {cache.get('date', 'inconnu')}")
        except Exception as e:
            log.warning(f"Cache illisible : {e}")
            cache = {}
    else:
        cache = {}


def save_cache(data: dict):
    """Sauvegarde les données dans le fichier JSON"""
    global cache
    cache = data
    with open(CACHE_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    log.info(f"Cache sauvegardé pour {data.get('date')}")


def parse_number(s: str) -> float:
    """Convertit '1 980' ou '-4.81%' en float"""
    if not s:
        return 0.0
    s = s.strip().replace(" ", "").replace("%", "").replace(",", ".")
    try:
        return float(s)
    except:
        return 0.0


async def scrape_sikafinance() -> dict:
    """
    Scrape les cours BRVM depuis sikafinance.com
    Retourne un dict structuré ou None si échec
    """
    url = "https://www.sikafinance.com/marches/aaz"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "fr-FR,fr;q=0.9",
        "Referer": "https://www.sikafinance.com/",
    }

    # Secteurs BRVM par symbole
    SECTORS = {
        "SDSC":"Transport","BOAB":"Finance","BOABF":"Finance","BOAC":"Finance",
        "BOAM":"Finance","BOAN":"Finance","BOAS":"Finance","BICB":"Finance",
        "BNBC":"Industrie","BICC":"Finance","CFAC":"Distribution","CIEC":"Energie",
        "CBIBF":"Finance","SEMC":"Industrie","ECOC":"Finance","SIVC":"Industrie",
        "ETIT":"Finance","FTSC":"Industrie","LNBB":"Distribution","SVOC":"Transport",
        "NEIC":"Distribution","NTLC":"Distribution","NSBC":"Finance","ONTBF":"Télécom",
        "ORGT":"Finance","ORAC":"Télécom","PALC":"Agriculture","SAFC":"Agriculture",
        "SPHC":"Agriculture","ABJC":"Transport","STAC":"Industrie","SGBC":"Finance",
        "CABC":"Industrie","SICC":"Agriculture","STBC":"Industrie","SMBC":"Industrie",
        "SIBC":"Finance","SDCC":"Energie","SOGC":"Agriculture","SOLC":"Distribution",
        "SNTS":"Télécom","SCRC":"Agriculture","TTLC":"Energie","TTLS":"Energie",
        "TRAC":"Transport","UNLC":"Distribution","UNXC":"Industrie","PRSC":"Energie",
    }

    try:
        async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
            r = await client.get(url, headers=headers)
            r.raise_for_status()

        soup = BeautifulSoup(r.text, "html.parser")
        tables = soup.find_all("table")

        stocks = []
        indices = []

        for table in tables:
            rows = table.find_all("tr")
            for row in rows:
                cols = row.find_all("td")
                if len(cols) >= 6:
                    try:
                        # Nom/lien de l'action
                        link = cols[0].find("a")
                        if not link:
                            continue
                        name_full = link.text.strip()
                        href = link.get("href", "")

                        # Extraire le symbole depuis l'URL (ex: /marches/cotation_BOAC.ci)
                        sym_match = re.search(r"cotation_([A-Z0-9]+)", href, re.IGNORECASE)
                        if not sym_match:
                            continue
                        sym = sym_match.group(1).upper()

                        # Parser les colonnes
                        # Table actions: Nom | Ouv | Haut | Bas | Vol(titres) | Vol(XOF) | Dernier | Variation
                        if len(cols) >= 8:
                            open_p  = parse_number(cols[1].text)
                            high_p  = parse_number(cols[2].text)
                            low_p   = parse_number(cols[3].text)
                            vol_t   = int(parse_number(cols[4].text))
                            vol_xof = int(parse_number(cols[5].text))
                            price   = parse_number(cols[6].text)
                            chg_txt = cols[7].text.strip().replace("%","").replace(",",".")
                            chg     = float(chg_txt) if chg_txt not in ["-",""] else 0.0

                            stocks.append({
                                "sym":    sym,
                                "name":   name_full,
                                "sect":   SECTORS.get(sym, "Autre"),
                                "open":   open_p,
                                "high":   high_p,
                                "low":    low_p,
                                "price":  price,
                                "chg":    chg,
                                "vol":    vol_t,
                                "volXOF": vol_xof,
                            })
                        # Table indices: Nom | Ouv | Haut | Bas | Dernier | Variation
                        elif len(cols) == 6:
                            val = parse_number(cols[4].text)
                            chg = parse_number(cols[5].text)
                            if val > 0:
                                indices.append({
                                    "name":   name_full,
                                    "value":  val,
                                    "change": chg,
                                })
                    except Exception:
                        continue

        if len(stocks) < 10:
            log.warning(f"Scraping insuffisant : seulement {len(stocks)} titres trouvés")
            return None

        today = datetime.now(ABIDJAN_TZ).strftime("%Y-%m-%d")
        log.info(f"✅ Scraping réussi : {len(stocks)} titres, {len(indices)} indices")

        return {
            "date":    today,
            "updated": datetime.now(ABIDJAN_TZ).isoformat(),
            "source":  "sikafinance.com (live)",
            "indices": indices[:5],  # BRVM Composite, BRVM 30, etc.
            "stocks":  stocks,
        }

    except Exception as e:
        log.error(f"❌ Erreur scraping sikafinance : {e}")
        return None


async def daily_scrape():
    """Tâche planifiée : scrape chaque jour après clôture BRVM (16h30 Abidjan)"""
    log.info("🕓 Lancement scraping automatique BRVM...")
    data = await scrape_sikafinance()
    if data:
        save_cache(data)
        log.info(f"✅ Cache mis à jour : {data['date']}, {len(data['stocks'])} titres")
    else:
        log.warning("⚠️ Scraping échoué — conservation du cache existant")


# ─── SCHEDULER : tous les jours à 17h00 heure Abidjan
scheduler = AsyncIOScheduler(timezone=ABIDJAN_TZ)
scheduler.add_job(daily_scrape, "cron", hour=17, minute=0)


# ─── ROUTES API ───────────────────────────────────────────────

@app.get("/")
def root():
    return {
        "service": "FinPulse API",
        "version": "1.0",
        "endpoints": ["/brvm", "/brvm/stocks", "/brvm/indices", "/health", "/refresh"],
        "doc": "/docs"
    }


@app.get("/brvm")
def get_brvm():
    """Retourne toutes les données BRVM (actions + indices)"""
    data = cache if cache else FALLBACK_DATA
    return JSONResponse(content={
        "ok":      True,
        "date":    data.get("date"),
        "source":  data.get("source"),
        "updated": data.get("updated", data.get("date")),
        "indices": data.get("indices", []),
        "stocks":  data.get("stocks", []),
        "count":   len(data.get("stocks", [])),
    })


@app.get("/brvm/stocks")
def get_stocks(sect: str = None):
    """Retourne uniquement les actions, filtrables par secteur"""
    data = cache if cache else FALLBACK_DATA
    stocks = data.get("stocks", [])
    if sect:
        stocks = [s for s in stocks if s.get("sect", "").lower() == sect.lower()]
    return JSONResponse(content={
        "ok":     True,
        "date":   data.get("date"),
        "count":  len(stocks),
        "stocks": stocks,
    })


@app.get("/brvm/indices")
def get_indices():
    """Retourne uniquement les indices BRVM"""
    data = cache if cache else FALLBACK_DATA
    return JSONResponse(content={
        "ok":      True,
        "date":    data.get("date"),
        "indices": data.get("indices", []),
    })


@app.get("/health")
def health():
    """Vérification état du serveur"""
    data = cache if cache else {}
    return {
        "status":       "ok",
        "cache_date":   data.get("date", "vide"),
        "cache_stocks": len(data.get("stocks", [])),
        "server_time":  datetime.now(ABIDJAN_TZ).isoformat(),
        "next_scrape":  "17:00 heure Abidjan (chaque jour ouvré)",
    }


@app.get("/refresh")
async def manual_refresh():
    """Forcer un rafraîchissement manuel (utile après déploiement)"""
    data = await scrape_sikafinance()
    if data:
        save_cache(data)
        return {"ok": True, "message": f"Données rafraîchies : {len(data['stocks'])} titres", "date": data["date"]}
    else:
        return JSONResponse(status_code=503, content={"ok": False, "message": "Scraping échoué — utilisation du cache"})


# ─── DÉMARRAGE ────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    load_cache()
    scheduler.start()

    # Si le cache est vide ou vieux (> 1 jour), scraper immédiatement
    today = datetime.now(ABIDJAN_TZ).date()
    cache_date_str = cache.get("date", "")
    needs_refresh = True
    if cache_date_str:
        try:
            cache_date = date.fromisoformat(cache_date_str)
            days_old = (today - cache_date).days
            if days_old <= 3:  # Weekend inclus
                needs_refresh = False
                log.info(f"Cache récent ({cache_date_str}), pas de scraping immédiat")
        except:
            pass

    if needs_refresh:
        log.info("Cache absent ou trop ancien — scraping immédiat...")
        data = await scrape_sikafinance()
        if data:
            save_cache(data)
        else:
            log.warning("Scraping initial échoué — utilisation des données de fallback")


@app.on_event("shutdown")
def shutdown():
    scheduler.shutdown()
