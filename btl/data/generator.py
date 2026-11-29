import os
import json
import hashlib
import random
import datetime
from pathlib import Path
from typing import List, Dict, Any

CATEGORIES = {
    "Smartphone": ["Apple", "Samsung", "Xiaomi", "Google", "Asus"],
    "Laptop": ["Apple", "Dell", "Lenovo", "Asus"],
    "Tablet": ["Apple", "Samsung", "Xiaomi"],
    "Accessories": ["Apple", "Sony", "Samsung"]
}

PRODUCTS_METADATA = [
    {"id": "iphone_15_pro", "name": "iPhone 15 Pro 128GB", "brand": "Apple", "category": "Smartphone", "base_price": 27990000},
    {"id": "iphone_15", "name": "iPhone 15 128GB", "brand": "Apple", "category": "Smartphone", "base_price": 19490000},
    {"id": "galaxy_s24_ultra", "name": "Samsung Galaxy S24 Ultra 256GB", "brand": "Samsung", "category": "Smartphone", "base_price": 29990000},
    {"id": "galaxy_s24", "name": "Samsung Galaxy S24 128GB", "brand": "Samsung", "category": "Smartphone", "base_price": 17990000},
    {"id": "xiaomi_14_pro", "name": "Xiaomi 14 Pro 256GB", "brand": "Xiaomi", "category": "Smartphone", "base_price": 16990000},
    {"id": "pixel_8_pro", "name": "Google Pixel 8 Pro 128GB", "brand": "Google", "category": "Smartphone", "base_price": 18500000},
    {"id": "rog_phone_8", "name": "Asus ROG Phone 8 Pro 512GB", "brand": "Asus", "category": "Smartphone", "base_price": 24990000},
    {"id": "macbook_pro_m3", "name": "MacBook Pro 14 M3 512GB", "brand": "Apple", "category": "Laptop", "base_price": 39990000},
    {"id": "macbook_air_m3", "name": "MacBook Air 13 M3 256GB", "brand": "Apple", "category": "Laptop", "base_price": 27490000},
    {"id": "dell_xps_15", "name": "Dell XPS 15 9530 Core i7", "brand": "Dell", "category": "Laptop", "base_price": 45990000},
    {"id": "thinkpad_x1_carbon", "name": "Lenovo ThinkPad X1 Carbon Gen 11", "brand": "Lenovo", "category": "Laptop", "base_price": 38990000},
    {"id": "ipad_pro_m4", "name": "iPad Pro 11 M4 OLED 256GB", "brand": "Apple", "category": "Tablet", "base_price": 28990000},
    {"id": "galaxy_tab_s9", "name": "Samsung Galaxy Tab S9 128GB", "brand": "Samsung", "category": "Tablet", "base_price": 16490000},
    {"id": "sony_wh1000xm5", "name": "Sony WH-1000XM5 Wireless Headphones", "brand": "Sony", "category": "Accessories", "base_price": 7990000},
    {"id": "airpods_pro_2", "name": "Apple AirPods Pro 2 USB-C", "brand": "Apple", "category": "Accessories", "base_price": 5490000}
]

POSITIVE_FEEDBACK_VI = [
    "Sản phẩm dùng rất mượt, pin trâu hơn mong đợi.",
    "Chất lượng hoàn thiện tuyệt vời, màn hình rất đẹp và sáng.",
    "Giao hàng nhanh, đóng gói cẩn thận, dùng 2 tuần chưa thấy lỗi gì.",
    "Camera chụp đêm rất ấn tượng, độ chi tiết cao.",
    "Rất hài lòng với quyết định nâng cấp lần này, 10/10."
]

NEGATIVE_FEEDBACK_VI = [
    "Máy nhanh nóng khi dùng 4G hoặc quay video 4K.",
    "Pin tụt khá nhanh, chỉ được nửa ngày là phải cắm sạc.",
    "Sau cập nhật phần mềm xuất hiện sọc màn hình nhẹ.",
    "Giá hơi đắt so với trải nghiệm thực tế mang lại.",
    "Thiết kế dễ bám vân tay, loa ngoài hơi rè ở âm lượng lớn."
]

POSITIVE_FEEDBACK_EN = [
    "Excellent device, blazing fast performance and gorgeous display.",
    "Battery life easily lasts through a full heavy-use day.",
    "Build quality is superb, feels very premium in hand.",
    "Cameras are outstanding in low light conditions.",
    "Highly recommended! Worth every single penny."
]

NEGATIVE_FEEDBACK_EN = [
    "Device gets surprisingly warm during intensive multitasking.",
    "Battery drainage issue observed after recent firmware update.",
    "Customer service was unresponsive when reporting cosmetic defect.",
    "Overpriced for the features offered compared to competitors.",
    "Occasional software glitch causing random restarts."
]

from typing import List, Dict, Any, Optional
from config.settings import settings
from ingestion.privacy import anonymize_user_id

SYNTHETIC_ID_SALT = "sentinel-pii-v1"


def synthetic_user_id(raw_uid: Any, remove: bool = False) -> str:
    """Reproducible pseudonym for an invented user; the salt is public, so never for a real person."""
    if remove or raw_uid is None:
        return anonymize_user_id(None)
    return "anon_" + hashlib.sha256(f"{SYNTHETIC_ID_SALT}:{raw_uid}".encode("utf-8")).hexdigest()[:16]

def _input_fingerprint(value):
    encoded = json.dumps(value,sort_keys=True,ensure_ascii=False,default=str).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def tag_generated(records, seed=None, generator="deterministic_generator", config=None):
    """Label generated records without preserving a live-source evidence claim."""
    result = []
    for value in records:
        row = dict(value)
        if row.get('source'):
            row['simulated_channel'] = row['source']
        if row.get('source_url'):
            row['template_source_url'] = row.pop('source_url')
        for field in ('evidence_sha256', 'collection_run_id', 'source_record_id'):
            row.pop(field, None)
        row.update(source='synthetic_generator', source_group='simulation', source_name=generator,
                   acquisition_method='generated', generator_seed=str(seed) if seed is not None else None,
                   generator_config=json.dumps(dict(config or {},generator_version=1), sort_keys=True))
        result.append(row)
    return result


def generate_products(
    metadata: Optional[List[Dict[str, Any]]] = None,
    reference_date: Optional[datetime.datetime] = None,
    currency: Optional[str] = None,
    seed: Optional[int] = None,
    dirty_ratio: float = 0.0,
) -> List[Dict[str, Any]]:
    rng = random.Random(seed) if seed is not None else random
    products = []
    now = reference_date or datetime.datetime(2026, 9, 24, 8, 0, 0)
    meta_list = metadata or PRODUCTS_METADATA
    curr = currency or settings.analytics.default_currency

    for idx, p in enumerate(meta_list):
        prod = {
            "product_id": p["id"],
            "product_name": p["name"],
            "brand": p["brand"],
            "category": p["category"],
            "subcategory": p.get("subcategory", "Premium Tech"),
            "price": float(p["base_price"]),
            "currency": curr,
            "rating": round(rng.uniform(4.1, 4.9), 1),
            "review_count": rng.randint(150, 4500),
            "seller": f"{p['brand']} Official Store",
            "product_url": f"https://shop.sentinel.ai/p/{p['id']}",
            "image_url": f"https://assets.sentinel.ai/images/{p['id']}.jpg",
            "source": "catalog_sync",
            "created_at": (now - datetime.timedelta(days=60)).isoformat().replace("+00:00", "Z"),
            "updated_at": now.isoformat().replace("+00:00", "Z")
        }
        products.append(prod)

    if dirty_ratio > 0.0:
        dirty_count = max(1, int(round(len(products) * dirty_ratio)))
        for d in range(dirty_count):
            products.append({
                "product_id": f"bad_prod_{d+1:03d}",
                "product_name": "" if d % 2 == 0 else f"Invalid Price Product {d+1}",
                "brand": "Unknown",
                "category": "Smartphone",
                "subcategory": "Test",
                "price": -150000.0 if d % 2 == 1 else 10000000.0,
                "currency": curr,
                "rating": 4.5,
                "review_count": 0,
                "seller": "Test Store",
                "product_url": "https://shop.sentinel.ai/p/bad",
                "image_url": "",
                "source": "catalog_sync",
                "created_at": now.isoformat().replace("+00:00", "Z"),
                "updated_at": now.isoformat().replace("+00:00", "Z"),
            })
    return tag_generated(products, seed, "generate_products", {
        'reference_date':now.isoformat(),'currency':curr,'dirty_ratio':dirty_ratio,
        'metadata_sha256':_input_fingerprint(meta_list),'output_records':len(products)})

def generate_reviews(
    products: List[Dict[str, Any]],
    count: int = 1500,
    inject_anomalies: bool = True,
    start_date: Optional[datetime.datetime] = None,
    burst_product_id: Optional[str] = None,
    burst_count: int = 60,
    seed: Optional[int] = None,
    dirty_ratio: float = 0.0,
    duplicate_ratio: float = 0.0,
    remove_user_id: bool = False,
) -> List[Dict[str, Any]]:
    rng = random.Random(seed) if seed is not None else random
    reviews = []
    base_start = start_date or datetime.datetime(2026, 8, 20, 0, 0, 0)
    valid_prods = [p for p in products if p.get("price", 0) > 0 and p.get("product_name")] or products
    target_burst_prod = burst_product_id or (
        "iphone_15" if any(p["product_id"] == "iphone_15" for p in valid_prods) else valid_prods[0]["product_id"]
    )

    dirty_target = int(round(count * max(0.0, min(0.5, dirty_ratio))))
    dup_target = int(round(count * max(0.0, min(0.4, duplicate_ratio))))
    clean_base_count = max(1, count - dirty_target - dup_target)

    for i in range(clean_base_count):
        prod = rng.choice(valid_prods)
        delta_seconds = rng.randint(0, 35 * 86400)
        review_time = base_start + datetime.timedelta(seconds=delta_seconds)

        is_vi = rng.random() < 0.65
        lang = "vi" if is_vi else "en"

        # Rating bias towards 4 and 5 stars
        rating_roll = rng.random()
        if rating_roll < 0.60:
            rating = 5.0
            text = rng.choice(POSITIVE_FEEDBACK_VI if is_vi else POSITIVE_FEEDBACK_EN)
            title = "Rất hài lòng" if is_vi else "Great purchase"
        elif rating_roll < 0.85:
            rating = 4.0
            text = rng.choice(POSITIVE_FEEDBACK_VI if is_vi else POSITIVE_FEEDBACK_EN)
            title = "Tốt trong tầm giá" if is_vi else "Good overall"
        elif rating_roll < 0.93:
            rating = 3.0
            text = "Dùng tạm được, chưa thực sự ấn tượng." if is_vi else "Decent, but expected more."
            title = "Tạm ổn" if is_vi else "Average"
        elif rating_roll < 0.97:
            rating = 2.0
            text = rng.choice(NEGATIVE_FEEDBACK_VI if is_vi else NEGATIVE_FEEDBACK_EN)
            title = "Khá thất vọng" if is_vi else "Disappointed"
        else:
            rating = 1.0
            text = rng.choice(NEGATIVE_FEEDBACK_VI if is_vi else NEGATIVE_FEEDBACK_EN)
            title = "Không hài lòng" if is_vi else "Poor quality"

        raw_uid = f"usr_{rng.randint(1000, 9999)}"
        review = {
            "review_id": f"rv_{i+1:06d}",
            "product_id": prod["product_id"],
            "user_id": synthetic_user_id(raw_uid, remove=remove_user_id),
            "rating": rating,
            "review_title": title,
            "review_text": text,
            "review_date": review_time.isoformat().replace("+00:00", "Z"),
            "verified_purchase": rng.random() < 0.88,
            "helpful_count": rng.randint(0, 45),
            "source": rng.choice(["web_crawler", "mobile_app", "partner_api"]),
            "language": lang,
            "created_at": review_time.isoformat().replace("+00:00", "Z")
        }
        reviews.append(review)

    # Inject duplicate reviews (same review_id) when duplicate_ratio > 0
    for d in range(dup_target):
        src_rev = dict(reviews[d % len(reviews)])
        reviews.append(src_rev)

    # Inject malformed/quarantine reviews when dirty_ratio > 0
    for q in range(dirty_target):
        prod = valid_prods[q % len(valid_prods)]
        review_time = base_start + datetime.timedelta(days=10, seconds=q * 60)
        invalid_mode = q % 3
        reviews.append({
            "review_id": f"rv_dirty_{q+1:06d}",
            "product_id": prod["product_id"],
            "user_id": synthetic_user_id(f"usr_dirty_{q+1}", remove=remove_user_id),
            "rating": 9.5 if invalid_mode == 0 else (-1.0 if invalid_mode == 1 else 4.0),
            "review_title": "Dirty record",
            "review_text": "" if invalid_mode == 2 else "Out of bounds rating test record",
            "review_date": review_time.isoformat().replace("+00:00", "Z"),
            "verified_purchase": False,
            "helpful_count": 0,
            "source": "web_crawler",
            "language": "en",
            "created_at": review_time.isoformat().replace("+00:00", "Z"),
        })

    # Inject specific burst anomaly
    if inject_anomalies and target_burst_prod:
        burst_time = base_start + datetime.timedelta(days=31, hours=14)
        for b in range(burst_count):
            reviews.append({
                "review_id": f"rv_burst_{b+1:03d}",
                "product_id": target_burst_prod,
                "user_id": synthetic_user_id(f"usr_burst_{b+1}", remove=remove_user_id),
                "rating": 1.0 if b % 2 == 0 else 2.0,
                "review_title": "Lỗi màn hình sau update",
                "review_text": "Sau bản cập nhật iOS mới màn hình bị chớp xanh và nóng ran!",
                "review_date": (burst_time + datetime.timedelta(minutes=b)).isoformat().replace("+00:00", "Z"),
                "verified_purchase": True,
                "helpful_count": rng.randint(10, 80),
                "source": "mobile_app",
                "language": "vi",
                "created_at": (burst_time + datetime.timedelta(minutes=b)).isoformat().replace("+00:00", "Z")
            })

    return tag_generated(reviews, seed, "generate_reviews", {
        'requested_count':count,'inject_anomalies':inject_anomalies,'start_date':base_start.isoformat(),
        'burst_product_id':target_burst_prod,'burst_count':burst_count if inject_anomalies else 0,
        'dirty_ratio_requested':dirty_ratio,'effective_dirty_records':dirty_target,
        'duplicate_ratio_requested':duplicate_ratio,'effective_duplicate_records':dup_target,
        'remove_user_id':remove_user_id,'input_products_sha256':_input_fingerprint(products),
        'output_records':len(reviews)})

def generate_price_history(
    products: List[Dict[str, Any]],
    days_history: int = 35,
    start_date: Optional[datetime.datetime] = None,
    currency: Optional[str] = None,
    seed: Optional[int] = None,
) -> List[Dict[str, Any]]:
    rng = random.Random(seed) if seed is not None else random
    prices = []
    base_start = start_date or datetime.datetime(2026, 8, 20, 0, 0, 0)
    from spark.etl.normalizer import EntityNormalizer
    catalog_currencies = {EntityNormalizer.normalize_currency(row.get('currency')) for row in products
                          if row.get('currency') is not None}
    catalog_currencies.discard(None)
    if len(catalog_currencies) > 1:
        raise ValueError('Mixed catalog currency requires separate simulation runs')
    catalog_currency = next(iter(catalog_currencies),None)
    explicit_currency = EntityNormalizer.normalize_currency(currency)
    if currency is not None and explicit_currency is None:
        raise ValueError('Invalid simulation currency')
    if explicit_currency and catalog_currency and explicit_currency != catalog_currency:
        raise ValueError('Simulation currency differs from catalog; FX conversion is not configured')
    curr = explicit_currency or catalog_currency or settings.analytics.default_currency
    currency_source = 'explicit' if explicit_currency else ('catalog' if catalog_currency else 'configured_default')
    price_idx = 1

    for prod in products:
        base = prod["price"]
        if base <= 0:
            continue
        for day in range(days_history):
            cur_time = base_start + datetime.timedelta(days=day, hours=10)
            fluctuation = rng.uniform(-0.03, 0.03)
            precision = -4 if curr == 'VND' and base >= 10000 else 2
            raw_price = base * (1.0 + fluctuation)
            current_price = round(raw_price,precision)
            if current_price <= 0:
                current_price = raw_price

            # Anomaly injection for first product or galaxy_s24_ultra: sudden glitch drop
            is_anomaly_prod = prod["product_id"] == "galaxy_s24_ultra" or (prod == products[0] and len(products) == 1)
            if is_anomaly_prod and day == int(days_history * 0.65):
                raw_price = base * 0.15
                current_price = round(raw_price,precision)
                if current_price <= 0:
                    current_price = raw_price

            prices.append({
                "price_id": f"pr_{price_idx:06d}",
                "product_id": prod["product_id"],
                "price": float(current_price),
                "currency": curr,
                "seller": prod.get("seller", "Official Store"),
                "timestamp": cur_time.isoformat().replace("+00:00", "Z"),
                "source": "price_poller"
            })
            price_idx += 1

    return tag_generated(prices, seed, "generate_price_history", {
        'days_history':days_history,'start_date':base_start.isoformat(),'currency':curr,'currency_source':currency_source,
        'input_products_sha256':_input_fingerprint(products),'output_records':len(prices)})

def generate_streaming_events(
    products: List[Dict[str, Any]],
    count: int = 500,
    base_time: Optional[datetime.datetime] = None,
    seed: Optional[int] = None,
) -> List[Dict[str, Any]]:
    rng = random.Random(seed) if seed is not None else random
    events = []
    start_t = base_time or datetime.datetime(2026, 9, 24, 12, 0, 0)
    for i in range(count):
        prod = rng.choice(products)
        event_time = start_t + datetime.timedelta(seconds=i * 2)
        event_type = rng.choice(["NEW_REVIEW", "PRICE_UPDATE", "RATING_UPDATE"])

        if event_type == "NEW_REVIEW":
            payload = {"rating": rng.choice([4.0, 5.0, 5.0, 3.0]), "review_id": f"rv_stream_{i:04d}"}
        elif event_type == "PRICE_UPDATE":
            payload = {"old_price": prod["price"], "new_price": round(prod["price"] * rng.uniform(0.95, 1.05), -4)}
        else:
            payload = {"old_rating": prod.get("rating", 4.5), "new_rating": round(rng.uniform(4.0, 5.0), 1)}

        events.append({
            "event_id": f"evt_{i+1:06d}",
            "event_type": event_type,
            "product_id": prod["product_id"],
            "timestamp": event_time.isoformat().replace("+00:00", "Z"),
            "source": "stream_simulator",
            "payload": payload
        })
    return tag_generated(events, seed, "generate_streaming_events", {
        'requested_count':count,'base_time':start_t.isoformat(),'input_products_sha256':_input_fingerprint(products),
        'output_records':len(events)})

if __name__ == "__main__":
    prods = generate_products(seed=42)
    revs = generate_reviews(prods, count=1000, seed=42)
    prs = generate_price_history(prods, seed=42)
    evts = generate_streaming_events(prods, count=300, seed=42)
    print(f"Generated {len(prods)} products, {len(revs)} reviews, {len(prs)} price points, {len(evts)} events.")

