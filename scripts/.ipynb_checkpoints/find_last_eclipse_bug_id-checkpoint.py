from __future__ import annotations
import httpx

BASE = "https://bugs.eclipse.org/bugs/rest"

def get_json(path, params=None):
    r = httpx.get(BASE + path, params=params, timeout=30.0, headers={"User-Agent": "GBTD-FindLast/0.1"})
    return r.status_code, (r.json() if r.headers.get("content-type","").startswith("application/json") else {})

# statuses
st_code, st_payload = get_json("/configuration")
statuses = []
if st_code < 400 and isinstance(st_payload, dict) and isinstance(st_payload.get("bug_status"), list):
    for s in st_payload["bug_status"]:
        if isinstance(s, dict) and s.get("name"):
            statuses.append(s["name"])
        elif isinstance(s, str):
            statuses.append(s)

# product ids
ids = set()
for p in ("/product_selectable", "/product_accessible", "/product_enterable"):
    code, payload = get_json(p)
    if code < 400 and isinstance(payload, dict) and isinstance(payload.get("ids"), list):
        for x in payload["ids"]:
            try:
                ids.add(int(x))
            except Exception:
                pass

# resolve names
products = []
for pid in sorted(ids):
    code, payload = get_json(f"/product/{pid}", {"include_fields": "name,id"})
    if code < 400 and isinstance(payload, dict) and isinstance(payload.get("products"), list) and payload["products"]:
        name = payload["products"][0].get("name")
        if name:
            products.append(name)

max_id = None
max_product = None

for name in products:
    params = {
        "product": name,
        "include_fields": "id",
        "limit": 1,
        "offset": 0,
        "order": "bug_id",
        "sort": "DESC",
    }
    if statuses:
        params["bug_status"] = statuses

    code, payload = get_json("/bug", params)
    if code >= 400 or not isinstance(payload, dict):
        continue
    bugs = payload.get("bugs")
    if isinstance(bugs, list) and bugs:
        bid = bugs[0].get("id")
        if isinstance(bid, int) and (max_id is None or bid > max_id):
            max_id = bid
            max_product = name

print({"last_visible_bug_id": max_id, "product": max_product, "products_checked": len(products)})
