from lib.pg import PgConnect

class CdmRepository:
    def __init__(self, db: PgConnect) -> None:
        self._db = db

    def update_user_counters(self, payload: dict) -> None:
        with self._db.connection() as conn:
            with conn.cursor() as cur:
                user_id = str(payload['user']['id'])
                
                for p in payload.get('products', []):
                    prod_id = str(p['id'])
                    prod_name = str(p['name'])
                    cat_name = str(p['category'])

                    # 1. user_product_counters
                    cur.execute("""
                        INSERT INTO cdm.user_product_counters (user_id, product_id, product_name, order_cnt)
                        VALUES (md5(%s)::uuid, md5(%s)::uuid, %s, 1)
                        ON CONFLICT (user_id, product_id)
                        DO UPDATE SET
                            order_cnt = cdm.user_product_counters.order_cnt + 1,
                            product_name = EXCLUDED.product_name;
                    """, (user_id, prod_id, prod_name))

                    # 2. user_category_counters
                    cur.execute("""
                        INSERT INTO cdm.user_category_counters (user_id, category_id, category_name, order_cnt)
                        VALUES (md5(%s)::uuid, md5(%s)::uuid, %s, 1)
                        ON CONFLICT (user_id, category_id)
                        DO UPDATE SET
                            order_cnt = cdm.user_category_counters.order_cnt + 1,
                            category_name = EXCLUDED.category_name;
                    """, (user_id, cat_name, cat_name))