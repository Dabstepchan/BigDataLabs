"""Подготовка компактного реального среза E-commerce Clickstream (вариант 5, 2019-Oct)
для обучения ONNX-модели, инициализации Redis Feature Store и потокового генератора.

При наличии локальных партиций 2019-10-01..05 (или полного 2019-Oct.csv) формирует:
  - data/train_pairs.parquet   (обучение на 2019-10-04 по фичам 2019-10-01..03)
  - data/test_pairs.parquet    (валидация на 2019-10-05 по фичам 2019-10-01..04)
  - data/seed_features.json    (фичи пользователей/товаров и априорные статистики для Redis)
  - data/stream_events.jsonl   (реальные события 2019-10-05 для потокового генератора)
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
LANDING_GLOB = str(ROOT.parent / "BigData_3" / "work" / "landing" / "dt=*" / "hr=*" / "*.parquet")
RAW_CSV = ROOT.parent / "BigData_1" / "2019-Oct.csv"

PRIOR_VIEWS = 20.0
USER_MOD = 20  # 5% детерминированная выборка пользователей (как в ЛР-4)


def _source_sql() -> str:
    landing_dir = ROOT.parent / "BigData_3" / "work" / "landing"
    if landing_dir.exists() and list(landing_dir.glob("dt=*/hr=*/*.parquet")):
        return f"""
            SELECT
                CAST(strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') AS TIMESTAMP) AS event_time,
                event_type,
                CAST(product_id AS BIGINT) AS product_id,
                CAST(category_id AS BIGINT) AS category_id,
                COALESCE(NULLIF(category_code, ''), 'unknown') AS category_code,
                COALESCE(NULLIF(brand, ''), 'unknown') AS brand,
                CAST(price AS DOUBLE) AS price,
                CAST(user_id AS BIGINT) AS user_id,
                user_session
            FROM read_parquet('{LANDING_GLOB}')
            WHERE TRY_CAST(price AS DOUBLE) > 0 AND user_session IS NOT NULL AND user_session <> ''
        """
    if RAW_CSV.exists():
        return f"""
            SELECT
                CAST(strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') AS TIMESTAMP) AS event_time,
                event_type,
                CAST(product_id AS BIGINT) AS product_id,
                CAST(category_id AS BIGINT) AS category_id,
                COALESCE(NULLIF(category_code, ''), 'unknown') AS category_code,
                COALESCE(NULLIF(brand, ''), 'unknown') AS brand,
                CAST(price AS DOUBLE) AS price,
                CAST(user_id AS BIGINT) AS user_id,
                user_session
            FROM read_csv('{RAW_CSV}', header=true,
                          types={{'event_time': 'VARCHAR', 'category_id': 'BIGINT', 'brand': 'VARCHAR'}})
            WHERE event_time >= '2019-10-01' AND event_time < '2019-10-06'
              AND price > 0 AND user_session IS NOT NULL AND user_session <> ''
        """
    raise FileNotFoundError(
        "Не найдены исходные данные clickstream (2019-Oct.csv или BigData_3/work/landing)."
    )


def build_dataset() -> dict:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='600MB'; SET threads=2; SET preserve_insertion_order=false;")
    con.execute(f"CREATE TEMP VIEW events AS {_source_sql()}")

    total_rows = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    def _build_split(hist_start: str, hist_end: str, target_day: str, out_path: Path) -> int:
        con.execute(
            f"""
            COPY (
                WITH hist AS (
                    SELECT * FROM events
                    WHERE CAST(event_time AS DATE) >= DATE '{hist_start}'
                      AND CAST(event_time AS DATE) < DATE '{hist_end}'
                ),
                global_prior AS (
                    SELECT
                        COALESCE(SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) * 1.0
                                 / NULLIF(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END), 0), 0.03) AS g_cart_rate,
                        COALESCE(AVG(price) FILTER (WHERE event_type = 'view'), 250.0) AS g_avg_price
                    FROM hist
                ),
                u_hist AS (
                    SELECT
                        user_id,
                        COUNT(*) FILTER (WHERE event_type = 'view') AS u_views,
                        COUNT(*) FILTER (WHERE event_type = 'cart') AS u_carts,
                        COALESCE(AVG(price) FILTER (WHERE event_type = 'view'), 0.0) AS u_avg_price
                    FROM hist
                    WHERE user_id % {USER_MOD} = 0
                    GROUP BY user_id
                ),
                p_hist AS (
                    SELECT
                        product_id,
                        COUNT(*) FILTER (WHERE event_type = 'view') AS p_views,
                        COUNT(*) FILTER (WHERE event_type = 'cart') AS p_carts
                    FROM hist
                    GROUP BY product_id
                ),
                day_ev AS (
                    SELECT * FROM events
                    WHERE CAST(event_time AS DATE) = DATE '{target_day}'
                      AND user_id % {USER_MOD} = 0
                ),
                views AS (
                    SELECT
                        user_session,
                        product_id,
                        ANY_VALUE(user_id) AS user_id,
                        MIN(event_time) AS event_time,
                        ARG_MIN(price, event_time) AS price,
                        ARG_MIN(category_code, event_time) AS category_code,
                        ARG_MIN(brand, event_time) AS brand
                    FROM day_ev
                    WHERE event_type = 'view'
                    GROUP BY user_session, product_id
                ),
                -- Причинная (без утечки будущего) активность пользователя в сессии
                -- до момента первого просмотра товара включительно
                sess_vel AS (
                    SELECT
                        v.user_session,
                        v.product_id,
                        COUNT(e.event_time) AS session_velocity
                    FROM views v
                    JOIN day_ev e
                      ON e.user_session = v.user_session
                     AND e.event_type = 'view'
                     AND e.event_time <= v.event_time
                    GROUP BY v.user_session, v.product_id
                ),
                pos AS (
                    SELECT DISTINCT user_session, product_id
                    FROM day_ev
                    WHERE event_type IN ('cart', 'purchase')
                )
                SELECT
                    v.user_id,
                    v.product_id,
                    v.user_session,
                    v.event_time,
                    v.category_code,
                    v.brand,
                    CAST(v.price AS DOUBLE) AS price,
                    CAST(EXTRACT(HOUR FROM v.event_time) AS DOUBLE) AS hour,
                    CAST(COALESCE(u.u_views, 0) AS DOUBLE) AS u_views,
                    CAST(COALESCE(u.u_carts, 0) AS DOUBLE) AS u_carts,
                    CAST(CASE WHEN u.user_id IS NULL OR u.u_avg_price <= 0 THEN v.price ELSE u.u_avg_price END AS DOUBLE) AS u_avg_price,
                    CAST((COALESCE(u.u_carts, 0) + gp.g_cart_rate) / (COALESCE(u.u_views, 0) + 1.0) AS DOUBLE) AS u_cart_rate,
                    CAST(COALESCE(p.p_views, 0) AS DOUBLE) AS p_views,
                    CAST((COALESCE(p.p_carts, 0) + {PRIOR_VIEWS} * gp.g_cart_rate) / (COALESCE(p.p_views, 0) + {PRIOR_VIEWS}) AS DOUBLE) AS p_cart_rate,
                    CAST(CASE WHEN u.user_id IS NULL OR u.u_avg_price <= 0 THEN 1.0 ELSE v.price / GREATEST(u.u_avg_price, 1.0) END AS DOUBLE) AS price_ratio,
                    CAST(COALESCE(sv.session_velocity, 1) AS DOUBLE) AS session_velocity,
                    CAST(CASE WHEN u.user_id IS NULL THEN 1 ELSE 0 END AS INTEGER) AS is_cold_user,
                    CAST(CASE WHEN pos.product_id IS NOT NULL THEN 1 ELSE 0 END AS INTEGER) AS label
                FROM views v
                CROSS JOIN global_prior gp
                LEFT JOIN u_hist u ON u.user_id = v.user_id
                LEFT JOIN p_hist p ON p.product_id = v.product_id
                LEFT JOIN sess_vel sv ON sv.user_session = v.user_session AND sv.product_id = v.product_id
                LEFT JOIN pos ON pos.user_session = v.user_session AND pos.product_id = v.product_id
                ORDER BY v.event_time, v.user_id, v.product_id
                LIMIT 60000
            ) TO '{out_path}' (FORMAT parquet, COMPRESSION zstd)
            """
        )
        return con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_path}')").fetchone()[0]

    train_n = _build_split("2019-10-01", "2019-10-04", "2019-10-04", DATA_DIR / "train_pairs.parquet")
    test_n = _build_split("2019-10-01", "2019-10-05", "2019-10-05", DATA_DIR / "test_pairs.parquet")

    # Глобальные априорные значения для холодного старта (по 2019-10-01..04)
    g_cart_rate, g_avg_price = con.execute(
        """
        SELECT
            COALESCE(SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) * 1.0
                     / NULLIF(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END), 0), 0.03),
            COALESCE(AVG(price) FILTER (WHERE event_type = 'view'), 250.0)
        FROM events
        WHERE CAST(event_time AS DATE) < DATE '2019-10-05'
        """
    ).fetchone()

    # Выбираем реальный поток событий за 2019-10-05 (10 000 событий, микс warm и cold пользователей)
    stream_rows = con.execute(
        f"""
        SELECT
            strftime(event_time, '%Y-%m-%dT%H:%M:%SZ') AS orig_event_time,
            event_type,
            product_id,
            category_code,
            brand,
            ROUND(price, 2) AS price,
            user_id,
            user_session
        FROM events
        WHERE CAST(event_time AS DATE) = DATE '2019-10-05'
          AND user_id % {USER_MOD} = 0
        ORDER BY event_time, user_id, product_id
        LIMIT 10000
        """
    ).fetchall()

    stream_path = DATA_DIR / "stream_events.jsonl"
    stream_user_ids = set()
    stream_product_ids = set()
    with open(stream_path, "w", encoding="utf-8") as f:
        for idx, row in enumerate(stream_rows):
            orig_ts, ev_type, prod_id, cat_code, brand, price, user_id, sess = row
            stream_user_ids.add(int(user_id))
            stream_product_ids.add(int(prod_id))
            rec = {
                "event_id": f"ev-{idx:06d}",
                "orig_event_time": orig_ts,
                "event_type": ev_type,
                "product_id": int(prod_id),
                "category_code": cat_code,
                "brand": brand,
                "price": float(price),
                "user_id": int(user_id),
                "user_session": sess,
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # Исторические фичи пользователей и товаров (по 2019-10-01..04) для Redis Feature Store
    con.execute("CREATE TEMP TABLE s_users(user_id BIGINT)")
    con.executemany("INSERT INTO s_users VALUES (?)", [(u,) for u in sorted(stream_user_ids)])
    con.execute("CREATE TEMP TABLE s_prods(product_id BIGINT)")
    con.executemany("INSERT INTO s_prods VALUES (?)", [(p,) for p in sorted(stream_product_ids)])

    user_feats = con.execute(
        """
        SELECT
            e.user_id,
            COUNT(*) FILTER (WHERE e.event_type = 'view') AS u_views,
            COUNT(*) FILTER (WHERE e.event_type = 'cart') AS u_carts,
            ROUND(COALESCE(AVG(e.price) FILTER (WHERE e.event_type = 'view'), 0.0), 4) AS u_avg_price
        FROM events e
        JOIN s_users su ON su.user_id = e.user_id
        WHERE CAST(e.event_time AS DATE) < DATE '2019-10-05'
        GROUP BY e.user_id
        """
    ).fetchall()

    prod_feats = con.execute(
        """
        SELECT
            e.product_id,
            COUNT(*) FILTER (WHERE e.event_type = 'view') AS p_views,
            COUNT(*) FILTER (WHERE e.event_type = 'cart') AS p_carts,
            ROUND(COALESCE(AVG(e.price) FILTER (WHERE e.event_type = 'view'), 0.0), 4) AS p_avg_price,
            ANY_VALUE(e.category_code) AS category_code,
            ANY_VALUE(e.brand) AS brand
        FROM events e
        JOIN s_prods sp ON sp.product_id = e.product_id
        WHERE CAST(e.event_time AS DATE) < DATE '2019-10-05'
        GROUP BY e.product_id
        """
    ).fetchall()

    # Топ-20 популярных товаров по сглаженной конверсии (fallback-каталог для холодного старта)
    top_products = con.execute(
        f"""
        SELECT
            product_id,
            COUNT(*) FILTER (WHERE event_type = 'view') AS p_views,
            COUNT(*) FILTER (WHERE event_type = 'cart') AS p_carts,
            ROUND(AVG(price), 2) AS price,
            ANY_VALUE(category_code) AS category_code,
            ANY_VALUE(brand) AS brand
        FROM events
        WHERE CAST(event_time AS DATE) < DATE '2019-10-05'
        GROUP BY product_id
        HAVING COUNT(*) FILTER (WHERE event_type = 'view') >= 200
        ORDER BY (COUNT(*) FILTER (WHERE event_type = 'cart') + {PRIOR_VIEWS} * {g_cart_rate})
                 / (COUNT(*) FILTER (WHERE event_type = 'view') + {PRIOR_VIEWS}) DESC
        LIMIT 20
        """
    ).fetchall()

    seed = {
        "meta": {
            "source": "E-commerce Clickstream 2019-Oct (variant 5)",
            "history_period": "2019-10-01..2019-10-04",
            "stream_day": "2019-10-05",
            "total_source_events": int(total_rows),
            "prior_views": PRIOR_VIEWS,
            "global_cart_rate": round(float(g_cart_rate), 6),
            "global_avg_price": round(float(g_avg_price), 4),
        },
        "users": {
            str(u): {"u_views": int(v), "u_carts": int(c), "u_avg_price": float(ap)}
            for u, v, c, ap in user_feats
        },
        "products": {
            str(p): {
                "p_views": int(v),
                "p_carts": int(c),
                "p_avg_price": float(ap),
                "category_code": cc,
                "brand": br,
            }
            for p, v, c, ap, cc, br in prod_feats
        },
        "top_products": [
            {
                "product_id": int(p),
                "p_views": int(v),
                "p_carts": int(c),
                "price": float(pr),
                "category_code": cc,
                "brand": br,
            }
            for p, v, c, pr, cc, br in top_products
        ],
    }
    seed_path = DATA_DIR / "seed_features.json"
    with open(seed_path, "w", encoding="utf-8") as f:
        json.dump(seed, f, ensure_ascii=False)

    con.close()
    summary = {
        "total_source_events": int(total_rows),
        "train_pairs": int(train_n),
        "test_pairs": int(test_n),
        "stream_events": len(stream_rows),
        "seed_users": len(seed["users"]),
        "seed_products": len(seed["products"]),
        "cold_users_in_stream": len(stream_user_ids) - len(seed["users"]),
        "global_cart_rate": seed["meta"]["global_cart_rate"],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return summary


if __name__ == "__main__":
    build_dataset()
