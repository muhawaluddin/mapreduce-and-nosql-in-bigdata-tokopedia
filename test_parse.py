import os
import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
django.setup()

from config.mongodb import get_collection
from mapreduce.engine import _parse_price

col = get_collection('products')
for doc in col.find({'price': {'$ne': 0}}).limit(5):
    print("Name:", doc.get('product_name'))
    print("Price raw:", repr(doc.get('price')), type(doc.get('price')), "Parsed:", _parse_price(doc.get('price')))
    print("Sold count:", repr(doc.get('sold_count')), type(doc.get('sold_count')))
