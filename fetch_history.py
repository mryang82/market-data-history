"""market-data-history: 시장 데이터 일봉 히스토리 수집

GitHub Actions에서 실행 → data/*.csv 커밋.
- Yahoo (yfinance): 지수·ETF 종가 / 수정종가
- FRED: HY OAS, 금리 (FRED_API_KEY 시크릿 있으면 API, 없으면 fredgraph.csv)
- CNN Fear & Greed: whit3rabbit/fear-greed-data CSV
"""
import io
import json
import os
import signal
import sys
import time
import warnings

warnings.filterwarnings("ignore")
from datetime import datetime, timezone

import pandas as pd
import requests
import yfinance as yf

START = "2010-01-01"
OUT = "data"
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"}

YAHOO = {
    # 지수
    "SPX": "^GSPC", "NDX": "^NDX", "IXIC": "^IXIC", "RUT": "^RUT",
    # 변동성
    "VIX": "^VIX", "VIX3M": "^VIX3M", "VIX9D": "^VIX9D", "VVIX": "^VVIX",
    "VXN": "^VXN", "SKEW": "^SKEW",
    # ETF (섹터·신용·채권)
    "QQQ": "QQQ", "SPY": "SPY", "SOXX": "SOXX", "SMH": "SMH", "HYG": "HYG",
    "LQD": "LQD", "TLT": "TLT", "XLP": "XLP", "XLY": "XLY", "KRE": "KRE", "IWM": "IWM",
    # 매크로
    "DXY": "DX-Y.NYB", "TNX": "^TNX",
}

# ICE BofA(HY/IG OAS)는 FRED에서 최근 3년만 제공 → 장기 백테스트용 신용 대체지표로 무디스 BAA/AAA 스프레드 추가
FRED = ["BAMLH0A0HYM2", "BAMLC0A0CM", "BAA10Y", "AAA10Y", "DGS10", "DGS2", "T10Y2Y", "DGS3MO"]

# 장기 검증용 (2026-10-28): 큰 하락·큰 상승 대비 연구에 1990년대 이전 위기 포함 필요
LONG_YAHOO = {"SPX": "^GSPC", "SPXTR": "^SP500TR", "VIX": "^VIX", "DJI": "^DJI",
              "NDX": "^NDX", "IXIC": "^IXIC", "QQQ": "QQQ", "VXN": "^VXN",
              # 원자재 선물 연속물 (2026-12-19 추가, 2000~ 전후): 금·구리 (FRED에 일별 금·구리 가격이 없음)
              "GOLD_F": "GC=F", "COPPER_F": "HG=F",
              # 해외 가격지수(교차 검증, 2026-12-19)
              "N225": "^N225", "GDAXI": "^GDAXI", "FTSE": "^FTSE", "HSI": "^HSI", "KS11": "^KS11",
              # 소형주 지수 전체 기간 (2026-12-23 추가). 2010~ 값은 yahoo_close.csv에도 있음
              "RUT": "^RUT"}
# ETF 전체 기간 종가·수정종가 (2026-12-23 추가): 업종 상대강도·시장 폭 대용. long_yahoo.csv와 섞이지 않게 따로 저장
LONG_ETF = {"XLP": "XLP", "XLY": "XLY", "RSP": "RSP"}
# CBOE 풋콜 비율 공개 파일 (2026-12-23 추가). 과거 보관 파일이라 최근 값이 없을 수 있음 → manifest의 first/last로 확인
CBOE_PC = {k: f"https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/{k}pc.csv"
           for k in ("total", "equity", "index")}
LONG_FRED = ["UNRATE", "ICSA", "BAA10Y", "AAA10Y", "T10Y2Y", "T10Y3M", "DGS3MO", "TB3MS",
             "NFCI", "INDPRO", "USREC", "PAYEMS", "CPIAUCSL",
             # 원자재·환율 (2026-12-19 추가): WTI(1986~)·브렌트(1987~)·천연가스(1997~) 일별, 구리 월별(1990~), 원/달러 일별(1981~)
             "DCOILWTICO", "DCOILBRENTEU", "DHHNGSP", "PCOPPUSDM", "DEXKOUS"]
LONG_START = "1927-01-01"

FG_URL = "https://raw.githubusercontent.com/whit3rabbit/fear-greed-data/main/fear-greed.csv"


class Timeout(Exception):
    pass


def _alarm(signum, frame):
    raise Timeout("hard timeout")


signal.signal(signal.SIGALRM, _alarm)


def with_timeout(sec, fn, *a, **k):
    """요청이 멈춰도 sec초 뒤 강제 중단 (Linux 전용)"""
    signal.alarm(sec)
    try:
        return fn(*a, **k)
    finally:
        signal.alarm(0)


def fetch_yahoo(ticker, tries=3, start=None):
    for i in range(tries):
        try:
            df = with_timeout(60, yf.Ticker(ticker).history, start=start or START, interval="1d",
                              auto_adjust=False, timeout=30)
            if df is not None and len(df) > 0:
                df.index = pd.to_datetime(df.index).tz_localize(None).normalize()
                return df
            print(f"  ! {ticker} try{i+1}: empty")
        except Exception as e:
            print(f"  ! {ticker} try{i+1}: {e}")
        time.sleep(3 * (i + 1))
    return None


def fetch_fred(series, start=None):
    start = start or START
    key = os.environ.get("FRED_API_KEY", "").strip()
    if key:
        try:
            r = with_timeout(60, requests.get, "https://api.stlouisfed.org/fred/series/observations",
                             params={"series_id": series, "api_key": key, "file_type": "json",
                                     "observation_start": start}, timeout=(10, 30))
            r.raise_for_status()
            obs = r.json()["observations"]
            s = pd.Series({pd.Timestamp(o["date"]): o["value"] for o in obs})
            return pd.to_numeric(s, errors="coerce").rename(series), "api"
        except Exception as e:
            print(f"  ! FRED API {series}: {e} → fredgraph 시도")
    for i in range(2):
        try:
            r = with_timeout(60, requests.get, "https://fred.stlouisfed.org/graph/fredgraph.csv",
                             params={"id": series, "cosd": start}, headers=UA, timeout=(10, 40))
            r.raise_for_status()
            df = pd.read_csv(io.StringIO(r.text))
            s = pd.Series(pd.to_numeric(df.iloc[:, 1], errors="coerce").values,
                          index=pd.to_datetime(df.iloc[:, 0]), name=series)
            return s, "fredgraph"
        except Exception as e:
            print(f"  ! fredgraph {series} try{i+1}: {e}")
            time.sleep(5 * (i + 1))
    return None, "fail"


def keep_existing(new, path, kept):
    """새로 받은 값이 빈칸이면 저장돼 있던 값을 유지한다 (야후가 직전 거래일을 빈칸으로 주는 경우, 2026-12-24).

    새 값이 있으면 항상 새 값을 쓴다. 저장된 뒤 배당·분할로 과거 값이 조정됐으면 같은 비율로 맞춰 채운다.
    채운 칸은 kept에 {열: [날짜, ...]}로 남긴다.
    """
    if not os.path.exists(path):
        return new
    old = pd.read_csv(path, index_col=0, parse_dates=True)
    old = old[~old.index.duplicated(keep="last")]
    cols = [x for x in old.columns if x in new.columns]
    out = new.reindex(new.index.union(old.index[old[cols].notna().any(axis=1)]))
    for col in cols:
        prev = old[col].dropna()
        days = prev.index[out[col].reindex(prev.index).isna()]
        if len(days) == 0:
            continue
        both = pd.concat([prev, new[col]], axis=1, keys=["old", "new"]).dropna()
        ratio = both["new"] / both["old"]
        for day in days:
            near = ratio[ratio.index < day].tail(5)
            k = near.median() if len(near) else 1.0  # 중앙값: 장중 값이 하루 섞여도 비율이 흔들리지 않음
            out.loc[day, col] = prev[day] * (k if abs(k - 1) > 1e-4 else 1.0)
        kept[col] = [str(d.date()) for d in days]
        print(f"  = {os.path.basename(path)} {col}: 새 값이 빈칸이라 기존 값 유지 {len(days)}칸 (~{days[-1].date()})")
    out.index.name = "date"
    return out


def parse_cboe_pc(text):
    """머리말 줄 수가 파일마다 달라 'date'와 'call'이 함께 있는 줄을 열 이름으로 본다. 날짜별 call·put·ratio."""
    lines = text.splitlines()
    h = next(i for i, l in enumerate(lines) if "date" in l.lower() and "call" in l.lower() and "," in l)
    df = pd.read_csv(io.StringIO("\n".join(lines[h:])))
    df.columns = [str(c).strip().lower() for c in df.columns]
    pick = lambda f: next(c for c in df.columns if f(c))
    out = pd.DataFrame({"call": pd.to_numeric(df[pick(lambda c: c.startswith("call"))], errors="coerce"),
                        "put": pd.to_numeric(df[pick(lambda c: c.startswith("put"))], errors="coerce"),
                        "ratio": pd.to_numeric(df[pick(lambda c: "ratio" in c)], errors="coerce")})
    out.index = pd.to_datetime(df[pick(lambda c: "date" in c)], errors="coerce")
    out = out[out.index.notna()].dropna(how="all").sort_index()
    if out.empty:
        raise ValueError("행 없음")
    return out[~out.index.duplicated(keep="last")]


def main():
    os.makedirs(OUT, exist_ok=True)
    manifest = {"updated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "start": START, "yahoo": {}, "fred": {}, "fear_greed": {}}

    close, adj = {}, {}
    for name, tk in YAHOO.items():
        df = fetch_yahoo(tk)
        if df is None:
            manifest["yahoo"][name] = {"ticker": tk, "status": "fail"}
            print(f"✗ {name} ({tk})")
            continue
        close[name] = df["Close"]
        if "Adj Close" in df:
            adj[name] = df["Adj Close"]
        manifest["yahoo"][name] = {"ticker": tk, "status": "ok", "rows": int(len(df)),
                                   "first": str(df.index[0].date()), "last": str(df.index[-1].date())}
        print(f"✓ {name} {len(df)} rows → {df.index[-1].date()}")
        time.sleep(0.5)

    c = pd.DataFrame(close).sort_index()
    c.index.name = "date"
    manifest["kept"] = {k: {} for k in ("yahoo_close", "yahoo_adjclose", "long_yahoo", "long_etf")}
    keep_existing(c, f"{OUT}/yahoo_close.csv", manifest["kept"]["yahoo_close"]).round(4).to_csv(f"{OUT}/yahoo_close.csv")
    a = pd.DataFrame(adj).sort_index()
    a.index.name = "date"
    keep_existing(a, f"{OUT}/yahoo_adjclose.csv", manifest["kept"]["yahoo_adjclose"]).round(4).to_csv(f"{OUT}/yahoo_adjclose.csv")

    fr = []
    for s in FRED:
        ser, how = fetch_fred(s)
        if ser is None:
            manifest["fred"][s] = {"status": "fail"}
            print(f"✗ FRED {s}")
            continue
        ser = ser.dropna()
        fr.append(ser)
        manifest["fred"][s] = {"status": "ok", "via": how, "rows": int(len(ser)),
                               "last": str(ser.index[-1].date())}
        print(f"✓ FRED {s} ({how}) → {ser.index[-1].date()}")
    if fr:
        f = pd.concat(fr, axis=1).sort_index()
        f.index.name = "date"
        f.to_csv(f"{OUT}/fred.csv")

    try:
        r = with_timeout(60, requests.get, FG_URL, timeout=(10, 30))
        r.raise_for_status()
        g = pd.read_csv(io.StringIO(r.text))
        g.columns = ["date", "fear_greed", "rating"][: len(g.columns)]
        g.to_csv(f"{OUT}/fear_greed.csv", index=False)
        manifest["fear_greed"] = {"status": "ok", "rows": int(len(g)), "last": str(g["date"].iloc[-1])}
        print(f"✓ F&G → {g['date'].iloc[-1]}")
    except Exception as e:
        manifest["fear_greed"] = {"status": "fail", "error": str(e)}
        print(f"✗ F&G: {e}")

    # ── 장기 히스토리 (실패해도 기존 일일 데이터에는 영향 없음) ──
    manifest["long"] = {}
    try:
        lc = {}
        for name, tk in LONG_YAHOO.items():
            df = fetch_yahoo(tk, start=LONG_START)
            if df is None:
                manifest["long"][name] = {"ticker": tk, "status": "fail"}
                continue
            lc[name] = df["Close"]
            manifest["long"][name] = {"ticker": tk, "status": "ok", "rows": int(len(df)),
                                      "first": str(df.index[0].date())}
            print(f"✓ long {name} {len(df)} rows from {df.index[0].date()}")
        if lc:
            L = pd.DataFrame(lc).sort_index()
            L.index.name = "date"
            L = keep_existing(L, f"{OUT}/long_yahoo.csv", manifest["kept"]["long_yahoo"])
            L.round(4).to_csv(f"{OUT}/long_yahoo.csv")
        lf = []
        for s in LONG_FRED:
            ser, how = fetch_fred(s, start=LONG_START)
            if ser is None:
                manifest["long"][s] = {"status": "fail"}
                continue
            ser = ser.dropna()
            lf.append(ser)
            manifest["long"][s] = {"status": "ok", "via": how, "rows": int(len(ser)),
                                   "first": str(ser.index[0].date())}
            print(f"✓ long FRED {s} from {ser.index[0].date()}")
        if lf:
            f2 = pd.concat(lf, axis=1).sort_index()
            f2.index.name = "date"
            f2.to_csv(f"{OUT}/long_fred.csv")
    except Exception as e:
        manifest["long"]["error"] = str(e)
        print(f"✗ long history: {e}")

    # ── ETF 전체 기간·풋콜 (실패해도 위 데이터에는 영향 없음) ──
    manifest["long_etf"], manifest["cboe_putcall"] = {}, {}
    try:
        ec = {}
        for name, tk in LONG_ETF.items():
            df = fetch_yahoo(tk, start=LONG_START)
            if df is None:
                manifest["long_etf"][name] = {"ticker": tk, "status": "fail"}
                continue
            ec[f"{name}_close"], ec[f"{name}_adj"] = df["Close"], df["Adj Close"]
            manifest["long_etf"][name] = {"ticker": tk, "status": "ok", "rows": int(len(df)),
                                          "first": str(df.index[0].date()), "last": str(df.index[-1].date())}
            print(f"✓ long ETF {name} {len(df)} rows from {df.index[0].date()}")
        if len(ec) == 2 * len(LONG_ETF):
            E = pd.DataFrame(ec).sort_index()
            E.index.name = "date"
            E = keep_existing(E, f"{OUT}/long_etf.csv", manifest["kept"]["long_etf"])
            E.round(4).to_csv(f"{OUT}/long_etf.csv")
    except Exception as e:
        manifest["long_etf"]["error"] = str(e)
        print(f"✗ long ETF: {e}")
    pc = {}
    for k, url in CBOE_PC.items():
        try:
            r = with_timeout(60, requests.get, url, headers=UA, timeout=(10, 30))
            r.raise_for_status()
            d = parse_cboe_pc(r.text)
            for col in d.columns:
                pc[f"{k}_{col}"] = d[col]
            manifest["cboe_putcall"][k] = {"status": "ok", "rows": int(len(d)),
                                           "first": str(d.index[0].date()), "last": str(d.index[-1].date())}
            print(f"✓ CBOE {k} put/call {len(d)} rows {d.index[0].date()} → {d.index[-1].date()}")
        except Exception as e:
            manifest["cboe_putcall"][k] = {"status": "fail", "error": str(e)[:200]}
            print(f"✗ CBOE {k} put/call: {e}")
    if len(pc) == 3 * len(CBOE_PC):
        P = pd.DataFrame(pc).sort_index()
        P.index.name = "date"
        P.to_csv(f"{OUT}/cboe_putcall.csv")

    with open(f"{OUT}/manifest.json", "w") as fh:
        json.dump(manifest, fh, indent=2, ensure_ascii=False)

    # 최소 품질 기준: 핵심 시리즈 누락 시 실패 처리 (기존 데이터를 덮어쓰지 않도록)
    core_ok = all(manifest["yahoo"].get(k, {}).get("status") == "ok" for k in ("SPX", "NDX", "VIX"))
    if not core_ok or len(c) < 3000:
        print("❌ 핵심 시리즈(SPX/NDX/VIX) 누락 또는 행 수 부족 — 실패 처리")
        sys.exit(1)


if __name__ == "__main__":
    main()
