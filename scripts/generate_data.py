"""
Synthetic card data generator for the bank-platform project (PySpark).

Writes raw CSV files that mimic what lands in a bronze layer:

    <out>/customers/                       reference snapshot (messy names, casing, whitespace)
    <out>/customer_updates/                address changes, for SCD Type 2 practice
    <out>/accounts/                        cards/accounts, 1+ per customer
    <out>/merchants/                       merchants, some with messy name variants
    <out>/transactions/batch_date=YYYY-MM-DD/   one folder per daily batch

Built-in problems to practice on (all rates are adjustable):
    --dup-rate      duplicate transaction rows (same txn_id re-delivered later)
    --late-rate     late-arriving rows (event time 2-5 days before the batch date)
    --orphan-rate   transactions pointing at an account that does not exist
    --bad-day       one merchant gets ~40% of all transactions (data skew)

Examples (run from the bank-platform folder, with .venv-spark active):
    python scripts/generate_data.py                                  # small, normal day
    python scripts/generate_data.py --bad-day --batch-date 2026-11-17
    python scripts/generate_data.py --transactions 5000000 --skip-reference --batch-date 2026-11-18
"""
import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F

FIRST = ["James", "Mary", "Wei", "Priya", "Carlos", "Fatima", "Liam", "Olga", "Kenji", "Amara",
         "Noah", "Sofia", "Ravi", "Elena", "Omar", "Grace", "Luis", "Mei", "Ivan", "Zoe"]
LAST = ["Smith", "Johnson", "Chen", "Patel", "Garcia", "Khan", "Nguyen", "Ivanova", "Sato", "Okafor",
        "Brown", "Rossi", "Sharma", "Kim", "Lopez", "Davis", "Silva", "Tanaka", "Mueller", "Cohen"]
STATES = ["NY", "CA", "TX", "FL", "IL", "MO", "WA", "MA", "NJ", "GA", "PA", "OH", "AZ", "CO", "NC"]
SEGMENTS = ["Consumer"] * 7 + ["Small Business"] * 2 + ["Corporate"]
CARD_TYPES = ["Green", "Gold", "Gold", "Platinum", "Business"]
LIMITS = [3000, 5000, 10000, 15000, 25000, 50000]
ACCT_STATUS = ["ACTIVE"] * 18 + ["CLOSED", "SUSPENDED"]
CATEGORIES = [(5411, "Grocery"), (5812, "Restaurants"), (5541, "Gas Stations"), (4511, "Airlines"),
              (7011, "Hotels"), (5311, "Department Stores"), (5732, "Electronics"), (4814, "Telecom"),
              (5912, "Pharmacy"), (4121, "Rideshare")]
BRANDS = ["Fresh Mart", "Urban Bites", "QuickFuel", "SkyJet", "Grand Stay", "Metro Goods", "Volt Tech",
          "Connect Mobile", "Care Rx", "RideNow"]
CHANNELS = ["POS"] * 5 + ["ONLINE"] * 3 + ["CONTACTLESS"] * 2 + ["ATM"]
TXN_STATUS = ["APPROVED"] * 92 + ["DECLINED"] * 6 + ["REVERSED"] * 2

HOT_MERCHANT = "M0000001"  # the merchant that dominates on a bad day


def pick(values, seed):
    """Pick a random element from a Python list, per row."""
    arr = F.array(*[F.lit(v) for v in values])
    idx = (F.floor(F.rand(seed) * len(values)) + 1).cast("int")
    return F.element_at(arr, idx)


def messy(col, seed, rate=0.06):
    """In ~rate of rows, upper-case the value and add stray spaces (typical source-system mess)."""
    return F.when(F.rand(seed) < rate, F.upper(F.concat(F.lit("  "), col, F.lit(" ")))).otherwise(col)


def write_csv(df, path, files=1):
    (df.coalesce(files).write.mode("overwrite").option("header", True).csv(path))


def make_customers(spark, n, seed):
    c = spark.range(1, n + 1).withColumnRenamed("id", "n")
    c = (c.withColumn("customer_id", F.format_string("C%07d", F.col("n")))
          .withColumn("first_name", pick(FIRST, seed + 1))
          .withColumn("last_name", pick(LAST, seed + 2))
          .withColumn("state", pick(STATES, seed + 3))
          .withColumn("segment", pick(SEGMENTS, seed + 4))
          .withColumn("signup_date", F.date_add(F.lit("2018-01-01").cast("date"),
                                                (F.rand(seed + 5) * 2800).cast("int"))))
    c = c.withColumn("email", F.lower(F.concat(F.col("first_name"), F.lit("."), F.col("last_name"),
                                               F.col("n").cast("string"), F.lit("@example.com"))))
    # source-system mess: casing and whitespace in names, a few missing emails
    c = (c.withColumn("first_name", messy(F.col("first_name"), seed + 6))
          .withColumn("last_name", messy(F.col("last_name"), seed + 7))
          .withColumn("email", F.when(F.rand(seed + 8) < 0.03, F.lit(None)).otherwise(F.col("email"))))
    return c.select("customer_id", "first_name", "last_name", "email", "state", "segment", "signup_date")


def make_customer_updates(customers, seed, rate=0.04):
    """A few customers move to a new state: input for slowly changing dimension (SCD2) practice."""
    u = customers.where(F.rand(seed + 20) < rate).select("customer_id")
    return (u.withColumn("new_state", pick(STATES, seed + 21))
             .withColumn("change_date", F.date_add(F.lit("2026-01-01").cast("date"),
                                                   (F.rand(seed + 22) * 300).cast("int"))))


def make_accounts(spark, n_accounts, n_customers, seed):
    a = spark.range(1, n_accounts + 1).withColumnRenamed("id", "n")
    return (a.withColumn("account_id", F.format_string("A%07d", F.col("n")))
             .withColumn("customer_id", F.format_string(
                 "C%07d", (F.floor(F.rand(seed + 30) * n_customers) + 1).cast("int")))
             .withColumn("card_type", pick(CARD_TYPES, seed + 31))
             .withColumn("credit_limit", pick(LIMITS, seed + 32))
             .withColumn("open_date", F.date_add(F.lit("2018-01-01").cast("date"),
                                                 (F.rand(seed + 33) * 2900).cast("int")))
             .withColumn("status", pick(ACCT_STATUS, seed + 34))
             .select("account_id", "customer_id", "card_type", "credit_limit", "open_date", "status"))


def make_merchants(spark, n, seed):
    m = spark.range(1, n + 1).withColumnRenamed("id", "n")
    cat_idx = (F.floor(F.rand(seed + 40) * len(CATEGORIES)) + 1).cast("int")
    mcc = F.element_at(F.array(*[F.lit(c[0]) for c in CATEGORIES]), cat_idx)
    cat = F.element_at(F.array(*[F.lit(c[1]) for c in CATEGORIES]), cat_idx)
    brand = F.element_at(F.array(*[F.lit(b) for b in BRANDS]), cat_idx)
    m = (m.withColumn("merchant_id", F.format_string("M%07d", F.col("n")))
          .withColumn("mcc", mcc).withColumn("category", cat)
          .withColumn("merchant_name", F.concat(brand, F.lit(" #"), F.col("n").cast("string")))
          .withColumn("state", pick(STATES, seed + 41)))
    m = m.withColumn("merchant_name", messy(F.col("merchant_name"), seed + 42, rate=0.10))
    return m.select("merchant_id", "merchant_name", "mcc", "category", "state")


def make_transactions(spark, n_txn, n_accounts, n_merchants, batch_date, seed,
                      dup_rate, late_rate, orphan_rate, bad_day):
    t = spark.range(1, n_txn + 1).withColumnRenamed("id", "n")

    # which merchant: uniform, except on a bad day when ~40% of rows hit one merchant
    uniform_merchant = F.format_string("M%07d", (F.floor(F.rand(seed + 50) * n_merchants) + 1).cast("int"))
    merchant = (F.when(F.rand(seed + 51) < 0.40, F.lit(HOT_MERCHANT)).otherwise(uniform_merchant)
                if bad_day else uniform_merchant)

    # which account: valid, except a small share of orphans that point at no real account
    valid_account = F.format_string("A%07d", (F.floor(F.rand(seed + 52) * n_accounts) + 1).cast("int"))
    account = F.when(F.rand(seed + 53) < orphan_rate, F.lit("A9999999")).otherwise(valid_account)

    # event time = start of batch day + random second, minus 2-5 days for late-arriving rows
    day_start_s = F.unix_timestamp(F.lit(batch_date.isoformat()).cast("timestamp"))
    seconds_into_day = F.floor(F.rand(seed + 54) * 86399)
    is_late = F.rand(seed + 55) < late_rate
    days_back = F.floor(F.rand(seed + 56) * 4) + 2  # 2..5 days earlier
    event_ts = F.timestamp_seconds(
        day_start_s + seconds_into_day - F.when(is_late, days_back * 86400).otherwise(F.lit(0)))

    # lognormal-ish amounts: most small, a long tail of big ones
    amount = F.round(F.exp(F.randn(seed + 57) * 1.0 + 3.5), 2)

    t = (t.withColumn("txn_id", F.format_string("T%010d", F.col("n")))
          .withColumn("account_id", account)
          .withColumn("merchant_id", merchant)
          .withColumn("amount", amount)
          .withColumn("currency", F.lit("USD"))
          .withColumn("txn_ts", event_ts)
          .withColumn("channel", pick(CHANNELS, seed + 58))
          .withColumn("status", pick(TXN_STATUS, seed + 59))
          .withColumn("is_fraud", (F.rand(seed + 60) < 0.003).cast("int"))
          # the file is loaded the morning after the batch date
          .withColumn("ingested_at", F.lit((batch_date + timedelta(days=1)).isoformat()).cast("timestamp")
                      + F.expr("interval 2 hours"))
          .drop("n"))

    # make txn_id unique per batch: prefix with the batch date so batches never collide
    t = t.withColumn("txn_id", F.concat(F.lit(batch_date.strftime("%Y%m%d")), F.lit("-"), F.col("txn_id")))

    # duplicates: a share of rows is delivered twice, the second copy a few minutes later
    dups = (t.where(F.rand(seed + 61) < dup_rate)
             .withColumn("ingested_at", F.col("ingested_at") + F.expr("interval 5 minutes")))
    return t.unionByName(dups)


def main():
    p = argparse.ArgumentParser(description="Generate synthetic card data (raw CSV).")
    p.add_argument("--out", default="data/raw", help="output folder (default: data/raw)")
    p.add_argument("--customers", type=int, default=5000)
    p.add_argument("--merchants", type=int, default=500)
    p.add_argument("--transactions", type=int, default=100000, help="rows in this batch before duplicates")
    p.add_argument("--batch-date", default=None, help="YYYY-MM-DD (default: yesterday)")
    p.add_argument("--dup-rate", type=float, default=0.02)
    p.add_argument("--late-rate", type=float, default=0.03)
    p.add_argument("--orphan-rate", type=float, default=0.002)
    p.add_argument("--bad-day", action="store_true", help="one merchant gets ~40%% of transactions")
    p.add_argument("--skip-reference", action="store_true",
                   help="only write the transaction batch (customers/accounts/merchants already exist)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--files", type=int, default=4, help="number of transaction CSV files per batch")
    args = p.parse_args()

    batch_date = date.fromisoformat(args.batch_date) if args.batch_date else date.today() - timedelta(days=1)
    n_accounts = int(args.customers * 1.4)
    # reference data uses the base seed so it is identical every run; each batch gets its own seed
    batch_seed = args.seed + batch_date.toordinal()

    spark = (SparkSession.builder.master("local[*]").appName("generate_data")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    if not args.skip_reference:
        customers = make_customers(spark, args.customers, args.seed)
        write_csv(customers, os.path.join(args.out, "customers"))
        write_csv(make_customer_updates(customers, args.seed), os.path.join(args.out, "customer_updates"))
        write_csv(make_accounts(spark, n_accounts, args.customers, args.seed), os.path.join(args.out, "accounts"))
        write_csv(make_merchants(spark, args.merchants, args.seed), os.path.join(args.out, "merchants"))
        print(f"Reference data written: {args.customers} customers, {n_accounts} accounts, "
              f"{args.merchants} merchants")

    n_merchants = args.merchants
    if args.skip_reference:
        # use the real sizes of the reference data already on disk, so account/merchant IDs always match
        reader = spark.read.option("header", True)
        n_accounts = reader.csv(os.path.join(args.out, "accounts")).count()
        n_merchants = reader.csv(os.path.join(args.out, "merchants")).count()
        print(f"Using existing reference data: {n_accounts} accounts, {n_merchants} merchants")

    txns = make_transactions(spark, args.transactions, n_accounts, n_merchants, batch_date, batch_seed,
                             args.dup_rate, args.late_rate, args.orphan_rate, args.bad_day)
    out = os.path.join(args.out, "transactions", f"batch_date={batch_date.isoformat()}")
    write_csv(txns, out, files=args.files)

    # quick summary so you can see what was generated (reads the files back)
    written = spark.read.option("header", True).csv(out)
    total = written.count()
    distinct_ids = written.select("txn_id").distinct().count()
    top = (written.groupBy("merchant_id").count().orderBy(F.desc("count")).first())
    print(f"Batch {batch_date}: {total} rows written to {out}")
    print(f"  duplicate rows: {total - distinct_ids}")
    print(f"  busiest merchant: {top['merchant_id']} with {top['count'] / total:.1%} of rows"
          f"{'  <-- bad day (skew)' if args.bad_day else ''}")
    spark.stop()


if __name__ == "__main__":
    main()