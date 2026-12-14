import csv
import random
import uuid
from datetime import datetime, timedelta, timezone

from faker import Faker

fake = Faker()

TYPE_RANGES = {
    'deposit': (500, 50000),
    'withdrawal': (50, 20000),
    'transfer': (100, 30000),
    'card_payment': (5, 5000),
    'bill_payment': (20, 8000),
    'fee': (1, 150),
}

CATEGORIES = [
    'groceries', 'salary', 'rent', 'utilities', 'transport',
    'entertainment', 'health', 'education', 'restaurants',
    'online_shopping', 'airtime', 'other',
]

CURRENCIES = ['ZAR', 'NGN', 'USD']
STATUSES = ['completed', 'pending', 'failed']
STATUS_WEIGHTS = [92, 5, 3]

COLUMNS = [
    'transaction_id', 'account_id', 'customer_name', 'transaction_type',
    'category', 'merchant', 'amount', 'currency', 'status',
    'transaction_ts', 'batch_id',
]

def generate_rows(n, batch_id):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for _ in range(n):
        txn_type = random.choice(list(TYPE_RANGES))
        low, high = TYPE_RANGES[txn_type]
        moment = now - timedelta(seconds=random.randint(0, 3599))
        rows.append({
            'transaction_id': str(uuid.uuid4()),
            'account_id': 'ACC' + str(random.randint(100000, 999999)),
            'customer_name': fake.name(),
            'transaction_type': txn_type,
            'category': random.choice(CATEGORIES),
            'merchant': fake.company(),
            'amount': round(random.uniform(low, high), 2),
            'currency': random.choice(CURRENCIES),
            'status': random.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
            'transaction_ts': moment.strftime('%Y-%m-%d %H:%M:%S'),
            'batch_id': batch_id,
        })
    return rows

def write_csv(rows, path):
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)