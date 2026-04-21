#!/usr/bin/env python3
"""
Auto-update semanal — Dashboard Bobo Burgers & Bobo Cafe
Consulta Snowflake y regenera la seccion DATA del index.html
Corre cada lunes via GitHub Actions.
"""

import os, re, json, sys
from datetime import datetime, date
from collections import defaultdict
import snowflake.connector

# ── Store IDs (6 tiendas totales)
BB_STORES = [
    {"id": "1930309594", "name": "Bobo Burgers Napoles"},
    {"id": "1930186265", "name": "Bobo Burgers Condesa"},
    {"id": "1930272846", "name": "Bobo Burgers Roma Norte"},
]
BC_STORES = [
    {"id": "1930314161", "name": "Bobo Cafe Napoles"},
    {"id": "1930296362", "name": "Bobo Cafe Condesa"},
    {"id": "1930296361", "name": "Bobo Cafe Roma Norte"},
]
ALL_STORES = BB_STORES + BC_STORES
BB_IDS = {s["id"] for s in BB_STORES}
BC_IDS = {s["id"] for s in BC_STORES}
ALL_IDS_SQL = ", ".join(repr(s["id"]) for s in ALL_STORES)

# ── Garantias contractuales MXN (fijas por contrato Clausula 18)
GARANTIAS_MXN_MAP = {
    "2025-12": 3140977,
    "2026-01": 3695708,
    "2026-02": 3843537,
    "2026-03": 4025693,
    "2026-04": 4217124,
    "2026-05": 4450873,
}
META_MAYO = 4450873

MES_LBL = {
    "01": "Ene", "02": "Feb", "03": "Mar", "04": "Abr",
    "05": "May", "06": "Jun", "07": "Jul", "08": "Ago",
    "09": "Sep", "10": "Oct", "11": "Nov", "12": "Dic",
}

# ── Separador visual del HTML
SEP = "// " + "\u2550" * 66


def mlabel(dt, cur_m=None):
    mm = str(dt.month).zfill(2)
    lbl = MES_LBL[mm] + " " + str(dt.year)[2:]
    return lbl + ("*" if cur_m and dt.strftime("%Y-%m") == cur_m else "")


def mmof(val):
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m")
    return str(val)[:7]


# ══════════════════════════════════════════════════════════════════
#  CONEXION SNOWFLAKE
# ══════════════════════════════════════════════════════════════════
def connect():
    return snowflake.connector.connect(
        account   = os.environ["SNOWFLAKE_ACCOUNT"],    # rappiorg-hg51401
        user      = os.environ["SNOWFLAKE_USER"],       # raquel.acosta@rappi.com
        password  = os.environ["SNOWFLAKE_PASSWORD"],
        warehouse = os.environ["SNOWFLAKE_WAREHOUSE"],  # QUERY_DATA
        database  = os.environ["SNOWFLAKE_DATABASE"],   # FIVETRAN
        schema    = os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC"),
        role      = os.environ["SNOWFLAKE_ROLE"],       # RP_READ_ACCESS_PU_ROLE
    )


# ══════════════════════════════════════════════════════════════════
#  QUERIES
#  IMPORTANTE: si alguna falla con "column not found", ajusta el
#  nombre de columna aqui. Corre python update_dashboard.py --discover
#  para ver las columnas disponibles en cada tabla.
# ══════════════════════════════════════════════════════════════════
def q_growth(cur):
    cur.execute(f"""
        SELECT
            PARTNER_ID,
            DATE_TRUNC('month', DATE)   AS M,
            SUM(ORDERS)                 AS ORDERS,
            SUM(UNIQUE_USERS)           AS USERS,
            SUM(SALES_ML)               AS VC_USD,
            SUM(SESSION_STARTS)         AS SS,
            SUM(PLACED_ORDERS)          AS OP,
            COALESCE(SUM(MKD), 0)       AS MKD_USD
        FROM FOLLOW_UP_GROWTH_METRICS_DIMENSIONS
        WHERE PARTNER_ID IN ({ALL_IDS_SQL})
          AND DATE >= '2024-05-01'
        GROUP BY 1, 2
        ORDER BY 2, 1
    """)
    return cur.fetchall()


def q_orders_monthly(cur):
    cur.execute(f"""
        SELECT
            STORE_ID,
            DATE_TRUNC('month', CREATED_AT) AS M,
            COUNT(*)                         AS ORDERS,
            SUM(COMMISSIONABLE_VALUE)        AS VC_MXN
        FROM ORDER_DIMENSIONS
        WHERE STORE_ID IN ({ALL_IDS_SQL})
          AND CREATED_AT >= '2025-12-01'
        GROUP BY 1, 2
        ORDER BY 2, 1
    """)
    return cur.fetchall()


def q_orders_weekly(cur):
    cur.execute(f"""
        SELECT
            STORE_ID,
            DATE_TRUNC('week', CREATED_AT) AS W,
            SUM(COMMISSIONABLE_VALUE)       AS VC_MXN
        FROM ORDER_DIMENSIONS
        WHERE STORE_ID IN ({ALL_IDS_SQL})
          AND CREATED_AT >= '2025-12-01'
        GROUP BY 1, 2
        ORDER BY 2, 1
    """)
    return cur.fetchall()


def q_ops(cur):
    cur.execute(f"""
        SELECT
            PARTNER_ID,
            DATE_TRUNC('month', DATE)   AS M,
            SUM(ORDERS)                 AS ORDERS,
            AVG(DEFECT_RATE)            AS DEFECT_RATE,
            AVG(CANCEL_RATE)            AS CANCEL_RATE,
            AVG(CANCEL_PARTNER_RATE)    AS CANCEL_PARTNER_RATE,
            AVG(AVAILABILITY)           AS AVA,
            AVG(COOKING_TIME_MIN)       AS COOKING_MIN,
            AVG(DELIVERY_TIME_MIN)      AS DELIVERY_MIN,
            AVG(PREP_TIME_MIN)          AS PREP_MIN
        FROM FOLLOW_UP_OPS_METRICS
        WHERE PARTNER_ID IN ({ALL_IDS_SQL})
          AND DATE >= '2025-12-01'
        GROUP BY 1, 2
        ORDER BY 2, 1
    """)
    return cur.fetchall()


def q_products(cur):
    results = {}
    for brand, ids in [
        ("BB", ", ".join(repr(i) for i in BB_IDS)),
        ("BC", ", ".join(repr(i) for i in BC_IDS)),
    ]:
        cur.execute(f"""
            SELECT PRODUCT_NAME, CATEGORY,
                   SUM(QUANTITY) AS UNITS,
                   SUM(REVENUE)  AS REVENUE_MXN
            FROM ORDER_PRODUCT_DETAILS
            WHERE STORE_ID IN ({ids})
              AND CREATED_AT >= '2025-12-01'
            GROUP BY 1, 2
            ORDER BY UNITS DESC
            LIMIT 8
        """)
        results[brand] = cur.fetchall()
    return results


def discover(cur):
    """Modo diagnostico: muestra columnas de cada tabla."""
    for tbl in ["FOLLOW_UP_GROWTH_METRICS_DIMENSIONS",
                "ORDER_DIMENSIONS", "FOLLOW_UP_OPS_METRICS"]:
        print(f"\n=== {tbl} ===")
        try:
            cur.execute(f"SELECT * FROM {tbl} LIMIT 1")
            cols = [d[0] for d in cur.description]
            for c in cols:
                print(f"  {c}")
        except Exception as e:
            print(f"  ERROR: {e}")


# ══════════════════════════════════════════════════════════════════
#  PROCESAMIENTO
# ══════════════════════════════════════════════════════════════════
def build_h24(rows):
    cur_m = date.today().strftime("%Y-%m")
    bb, bc = defaultdict(lambda: [0, 0, 0.0, 0, 0]), defaultdict(lambda: [0, 0, 0.0, 0, 0])
    for pid, month, orders, users, vc, ss, op, mkd in rows:
        d = bb if str(pid) in BB_IDS else bc
        m = mmof(month)
        d[m][0] += int(orders or 0)
        d[m][1] += int(users or 0)
        d[m][2] += float(vc or 0)
        d[m][3] += int(ss or 0)
        d[m][4] += int(op or 0)

    def to_list(d, start):
        out = []
        for m in sorted(d):
            if m < start:
                continue
            o, u, v, s, p = d[m]
            cvr = round(p / s * 100, 2) if s > 0 else 0.0
            dt = datetime.strptime(m + "-01", "%Y-%m-%d").date()
            out.append([mlabel(dt, cur_m), o, u, round(v), s, p, cvr])
        return out

    return {"BB": to_list(bb, "2024-05"), "BC": to_list(bc, "2025-08")}


def build_monthly(rows):
    cur_m = date.today().strftime("%Y-%m")
    bb = defaultdict(lambda: {"o": 0, "v": 0.0})
    bc = defaultdict(lambda: {"o": 0, "v": 0.0})
    for sid, month, orders, vc in rows:
        d = bb if str(sid) in BB_IDS else bc
        m = mmof(month)
        d[m]["o"] += int(orders or 0)
        d[m]["v"] += float(vc or 0)

    months = sorted(m for m in GARANTIAS_MXN_MAP if m <= cur_m)
    meses, vbb, vbc, obb, obc, abb, abc = [], [], [], [], [], [], []
    for m in months:
        dt = datetime.strptime(m + "-01", "%Y-%m-%d").date()
        suf = "*" if m == cur_m else ""
        meses.append(MES_LBL[str(dt.month).zfill(2)] + " " + str(dt.year) + suf)
        b = bb.get(m, {"o": 0, "v": 0.0})
        c = bc.get(m, {"o": 0, "v": 0.0})
        vbb.append(round(b["v"]))
        vbc.append(round(c["v"]))
        obb.append(b["o"])
        obc.append(c["o"])
        abb.append(round(b["v"] / b["o"], 2) if b["o"] > 0 else 0)
        abc.append(round(c["v"] / c["o"], 2) if c["o"] > 0 else 0)

    gars = [GARANTIAS_MXN_MAP[m] for m in months]
    return meses, vbb, vbc, obb, obc, abb, abc, gars


def build_weekly(rows):
    bb, bc = defaultdict(float), defaultdict(float)
    for sid, week, vc in rows:
        w = mmof(week)[:10]
        (bb if str(sid) in BB_IDS else bc)[w] += float(vc or 0)
    weeks = sorted(set(list(bb) + list(bc)))
    lbs, vb, vc = [], [], []
    for w in weeks:
        dt = datetime.strptime(w, "%Y-%m-%d").date()
        lbs.append(MES_LBL[str(dt.month).zfill(2)] + " " + str(dt.day))
        vb.append(round(bb.get(w, 0)))
        vc.append(round(bc.get(w, 0)))
    return lbs, vb, vc


def build_ops(rows):
    cur_m = date.today().strftime("%Y-%m")
    by = defaultdict(dict)
    for pid, month, orders, df, cn, cnp, ava, ck, dl, pr in rows:
        m = mmof(month)
        by[str(pid)][m] = [
            int(orders or 0), round(float(df or 0), 2),
            round(float(cn or 0), 2), round(float(cnp or 0), 2),
            round(float(ava or 0), 2), round(float(ck or 0), 1),
            round(float(dl or 0), 1), round(float(pr or 0), 1),
        ]
    res = []
    for s in ALL_STORES:
        brand = "BB" if s["id"] in BB_IDS else "BC"
        monthly = []
        for m in sorted(by[s["id"]]):
            dt = datetime.strptime(m + "-01", "%Y-%m-%d").date()
            monthly.append([mlabel(dt, cur_m)] + by[s["id"]][m])
        res.append({"id": s["id"], "name": s["name"], "brand": brand, "monthly": monthly})
    return res


def build_comm(rows):
    cur_m = date.today().strftime("%Y-%m")
    by = defaultdict(dict)
    for pid, month, orders, users, vc, ss, op, mkd in rows:
        m = mmof(month)
        if m < "2025-12":
            continue
        cvr = round(op / ss * 100, 2) if ss and ss > 0 else 0.0
        by[str(pid)][m] = [
            int(orders or 0), int(users or 0), round(float(vc or 0)),
            int(ss or 0), cvr, round(float(mkd or 0)),
        ]
    res = []
    for s in ALL_STORES:
        brand = "BB" if s["id"] in BB_IDS else "BC"
        monthly = []
        for m in sorted(by[s["id"]]):
            dt = datetime.strptime(m + "-01", "%Y-%m-%d").date()
            monthly.append([mlabel(dt, cur_m)] + by[s["id"]][m])
        res.append({"id": s["id"], "name": s["name"], "brand": brand, "monthly": monthly})
    return res


# ══════════════════════════════════════════════════════════════════
#  GENERAR BLOQUE JS
# ══════════════════════════════════════════════════════════════════
def store_arr(stores):
    lines = []
    for s in stores:
        lines.append(
            "  {id:" + json.dumps(s["id"]) + ",name:" + json.dumps(s["name"]) +
            ",brand:" + json.dumps(s["brand"]) + ",monthly:" +
            json.dumps(s["monthly"], ensure_ascii=False) + "}"
        )
    return "[\n" + ",\n".join(lines) + "\n]"


def gen_data_block(h24, meses, vbb, vbc, obb, obc, abb, abc,
                   gars, sems, vsbb, vsbc, ops, comm, prods):
    today = date.today()
    bb_lbs = [r[0] for r in h24["BB"]]
    bc_idx = next((i for i, l in enumerate(bb_lbs) if "Ago" in l and "25" in l), 15)
    pbb = [{"name": r[0], "cat": r[1], "units": int(r[2]), "revenue": round(float(r[3]))}
           for r in prods.get("BB", [])]
    pbc = [{"name": r[0], "cat": r[1], "units": int(r[2]), "revenue": round(float(r[3]))}
           for r in prods.get("BC", [])]

    lines = [
        SEP,
        "//  DATA  \u2014 auto-generado " + today.strftime("%b %d, %Y"),
        SEP,
        "",
        "const H24 = {",
        "  BB: " + json.dumps(h24["BB"], ensure_ascii=False) + ",",
        "  BC: " + json.dumps(h24["BC"], ensure_ascii=False),
        "};",
        "const BC_START_IDX = " + str(bc_idx) + ";",
        "const MESES = " + json.dumps(meses, ensure_ascii=False) + ";",
        "const GARANTIAS_MXN = " + json.dumps(gars, ensure_ascii=False) + ";",
        "const META_MAYO = " + str(META_MAYO) + ";",
        "const VC_BB_MXN = " + json.dumps(vbb, ensure_ascii=False) + ";",
        "const VC_BC_MXN = " + json.dumps(vbc, ensure_ascii=False) + ";",
        "const VC_TOTAL_MXN = VC_BB_MXN.map((v,i) => v + VC_BC_MXN[i]);",
        "const ORDENES_BB = " + json.dumps(obb, ensure_ascii=False) + ";",
        "const ORDENES_BC = " + json.dumps(obc, ensure_ascii=False) + ";",
        "const AOV_BB = " + json.dumps(abb, ensure_ascii=False) + ";",
        "const AOV_BC = " + json.dumps(abc, ensure_ascii=False) + ";",
        "const SEMANAS = " + json.dumps(sems, ensure_ascii=False) + ";",
        "const VC_SEM_BB = " + json.dumps(vsbb, ensure_ascii=False) + ";",
        "const VC_SEM_BC = " + json.dumps(vsbc, ensure_ascii=False) + ";",
        "const PRODS_BB = " + json.dumps(pbb, ensure_ascii=False) + ";",
        "const PRODS_BC = " + json.dumps(pbc, ensure_ascii=False) + ";",
        "const OPS_STORES = " + store_arr(ops) + ";",
        "const COMM_STORES = " + store_arr(comm) + ";",
        "",
    ]
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════
#  ACTUALIZAR HTML
# ══════════════════════════════════════════════════════════════════
DATA_START_MARKER = "//  DATA"
DATA_END_MARKER   = "//  HELPERS"


def update_html(html, new_block):
    start = html.find(DATA_START_MARKER)
    end   = html.find(DATA_END_MARKER)
    if start == -1 or end == -1:
        raise ValueError("Marcadores DATA/HELPERS no encontrados en index.html")
    # retrocede al inicio de la linea
    line_start = html.rfind("\n", 0, start) + 1
    return html[:line_start] + new_block + "\n" + html[end:]


# ══════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════
def main():
    if "--discover" in sys.argv:
        print("Modo descubrimiento de esquema...")
        conn = connect()
        cur = conn.cursor()
        discover(cur)
        cur.close()
        conn.close()
        return

    print("Conectando a Snowflake...")
    try:
        conn = connect()
        cur = conn.cursor()
    except Exception as e:
        print(f"ERROR conexion: {e}")
        sys.exit(1)

    try:
        print("q_growth..."); grow = q_growth(cur); print(f"  {len(grow)} filas")
        print("q_orders_monthly..."); omth = q_orders_monthly(cur); print(f"  {len(omth)} filas")
        print("q_orders_weekly..."); owkl = q_orders_weekly(cur); print(f"  {len(owkl)} filas")
        print("q_ops..."); ops_r = q_ops(cur); print(f"  {len(ops_r)} filas")
        try:
            print("q_products...")
            prods = q_products(cur)
        except Exception as e:
            print(f"  Productos no disponibles: {e}")
            prods = {"BB": [], "BC": []}
    except Exception as e:
        print(f"ERROR en queries: {e}")
        print("Ajusta nombres de columnas en update_dashboard.py o corre --discover")
        cur.close(); conn.close()
        sys.exit(1)

    cur.close()
    conn.close()

    print("Procesando datos...")
    h24 = build_h24(grow)
    meses, vbb, vbc, obb, obc, abb, abc, gars = build_monthly(omth)
    sems, vsbb, vsbc = build_weekly(owkl)
    ops  = build_ops(ops_r)
    comm = build_comm(grow)

    new_block = gen_data_block(h24, meses, vbb, vbc, obb, obc, abb, abc,
                                gars, sems, vsbb, vsbc, ops, comm, prods)

    with open("index.html", "r", encoding="utf-8") as f:
        html = f.read()

    html = update_html(html, new_block)
    html = re.sub(
        r"Datos reales Snowflake \xb7 [A-Za-z]+ \d+, \d+",
        "Datos reales Snowflake \xb7 " + date.today().strftime("%b %d, %Y"),
        html,
    )

    with open("index.html", "w", encoding="utf-8") as f:
        f.write(html)

    print(f"Dashboard actualizado {date.today()}")
    print(f"  BB: {len(h24['BB'])} meses | BC: {len(h24['BC'])} meses | Semanas: {len(sems)}")


if __name__ == "__main__":
    main()
