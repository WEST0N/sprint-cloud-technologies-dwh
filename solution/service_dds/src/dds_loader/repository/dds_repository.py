import uuid
from datetime import datetime
from typing import Any, Dict
from lib.pg import PgConnect

class DdsRepository:
    def __init__(self, db: PgConnect) -> None:
        self._db = db

    def insert_order(self, payload: Dict[str, Any]) -> None:
        with self._db.connection() as conn:
            with conn.cursor() as cur:
                p = payload 
                user = p['user']
                rest = p['restaurant']
                load_dt = datetime.utcnow()
                src = 'stg-service-orders'

                # --- HUBS ---
                cur.execute("INSERT INTO dds.h_user(h_user_pk, user_id, load_dt, load_src) VALUES (md5(%s)::uuid, %s, %s, %s) ON CONFLICT DO NOTHING", (user['id'], user['id'], load_dt, src))
                cur.execute("INSERT INTO dds.h_order(h_order_pk, order_id, order_dt, load_dt, load_src) VALUES (md5(%s)::uuid, %s, %s, %s, %s) ON CONFLICT DO NOTHING", (str(p['id']), p['id'], p['date'], load_dt, src))
                cur.execute("INSERT INTO dds.h_restaurant(h_restaurant_pk, restaurant_id, load_dt, load_src) VALUES (md5(%s)::uuid, %s, %s, %s) ON CONFLICT DO NOTHING", (rest['id'], rest['id'], load_dt, src))

                # --- LINKS ---
                cur.execute("INSERT INTO dds.l_order_user(hk_order_user_pk, h_order_pk, h_user_pk, load_dt, load_src) VALUES (md5(%s || %s)::uuid, md5(%s)::uuid, md5(%s)::uuid, %s, %s) ON CONFLICT DO NOTHING", (str(p['id']), user['id'], str(p['id']), user['id'], load_dt, src))

                # --- SATELLITES ---
                cur.execute("""INSERT INTO dds.s_user_names(h_user_pk, username, userlogin, load_dt, load_src, hk_user_names_hashdiff) 
                               VALUES (md5(%s)::uuid, %s, %s, %s, %s, md5(%s || %s)::uuid) ON CONFLICT DO NOTHING""", 
                            (user['id'], user['name'], user['login'], load_dt, src, user['name'], user['login']))
                
                cur.execute("""INSERT INTO dds.s_order_cost(h_order_pk, cost, payment, load_dt, load_src, hk_order_cost_hashdiff) 
                               VALUES (md5(%s)::uuid, %s, %s, %s, %s, md5(%s || %s)::uuid) ON CONFLICT DO NOTHING""", 
                            (str(p['id']), p['cost'], p['payment'], load_dt, src, str(p['cost']), str(p['payment'])))

                cur.execute("""INSERT INTO dds.s_order_status(h_order_pk, status, load_dt, load_src, hk_order_status_hashdiff) 
                               VALUES (md5(%s)::uuid, %s, %s, %s, md5(%s)::uuid) ON CONFLICT DO NOTHING""", 
                            (str(p['id']), p['status'], load_dt, src, p['status']))

                # --- PRODUCTS & CATEGORIES ---
                for prod in p['products']:
                    # HUBS
                    cur.execute("INSERT INTO dds.h_product(h_product_pk, product_id, load_dt, load_src) VALUES (md5(%s)::uuid, %s, %s, %s) ON CONFLICT DO NOTHING", (prod['id'], prod['id'], load_dt, src))
                    cur.execute("INSERT INTO dds.h_category(h_category_pk, category_name, load_dt, load_src) VALUES (md5(%s)::uuid, %s, %s, %s) ON CONFLICT DO NOTHING", (prod['category'], prod['category'], load_dt, src))
                    
                    # LINKS
                    cur.execute("INSERT INTO dds.l_order_product(hk_order_product_pk, h_order_pk, h_product_pk, load_dt, load_src) VALUES (md5(%s || %s)::uuid, md5(%s)::uuid, md5(%s)::uuid, %s, %s) ON CONFLICT DO NOTHING", (str(p['id']), prod['id'], str(p['id']), prod['id'], load_dt, src))
                    
                    cur.execute("INSERT INTO dds.l_product_category(hk_product_category_pk, h_product_pk, h_category_pk, load_dt, load_src) VALUES (md5(%s || %s)::uuid, md5(%s)::uuid, md5(%s)::uuid, %s, %s) ON CONFLICT DO NOTHING", (prod['id'], prod['category'], prod['id'], prod['category'], load_dt, src))
                    
                    cur.execute("INSERT INTO dds.l_product_restaurant(hk_product_restaurant_pk, h_product_pk, h_restaurant_pk, load_dt, load_src) VALUES (md5(%s || %s)::uuid, md5(%s)::uuid, md5(%s)::uuid, %s, %s) ON CONFLICT DO NOTHING", (prod['id'], rest['id'], prod['id'], rest['id'], load_dt, src))
                    
                    # SATELLITES
                    cur.execute("""INSERT INTO dds.s_product_names(h_product_pk, name, load_dt, load_src, hk_product_names_hashdiff) 
                                   VALUES (md5(%s)::uuid, %s, %s, %s, md5(%s)::uuid) ON CONFLICT DO NOTHING""", 
                                (prod['id'], prod['name'], load_dt, src, prod['name']))