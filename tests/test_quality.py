from datetime import datetime

from src.quality import validate

RULES = {
    "price_positive": "price > 0",
    "order_id_not_null": "order_id IS NOT NULL",
}


def make_df(spark, rows):
    return spark.createDataFrame(rows, "order_id string, price double")


def test_valid_row_goes_to_valid(spark):
    valid, invalid = validate(make_df(spark, [("A1", 50.0)]), RULES)
    assert valid.count() == 1
    assert invalid.count() == 0


def test_negative_price_goes_to_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", -5.0)]), RULES)
    assert valid.count() == 0
    assert invalid.count() == 1


def test_zero_price_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", 0.0)]), RULES)
    assert invalid.count() == 1


def test_null_price_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", None)]), RULES)
    assert invalid.count() == 1


def test_null_order_id_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [(None, 10.0)]), RULES)
    assert invalid.count() == 1


def test_invalid_row_names_the_broken_rule(spark):
    _, invalid = validate(make_df(spark, [("A1", -5.0)]), RULES)
    assert invalid.collect()[0]["_failed_rules"] == ["price_positive"]


def test_row_breaking_two_rules_lists_both(spark):
    _, invalid = validate(make_df(spark, [(None, -5.0)]), RULES)
    broken = sorted(invalid.collect()[0]["_failed_rules"])
    assert broken == ["order_id_not_null", "price_positive"]


def test_valid_and_invalid_add_up_to_total(spark):
    df = make_df(spark, [("A1", 50.0), ("A2", -1.0), (None, 10.0), ("A4", None), ("A5", 7.5)])
    valid, invalid = validate(df, RULES)
    assert valid.count() == 2
    assert invalid.count() == 3
    assert valid.count() + invalid.count() == df.count()


def test_helper_column_only_in_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", 50.0), ("A2", -1.0)]), RULES)
    assert "_failed_rules" not in valid.columns
    assert "_failed_rules" in invalid.columns


def test_delivery_date_rule(spark):
    rules = {"delivery_not_before_purchase": "delivered IS NULL OR delivered >= purchase"}
    df = spark.createDataFrame(
        [
            (datetime(2018, 1, 10), datetime(2018, 1, 15)),  # ok
            (datetime(2018, 1, 10), None),                   # ainda não entregue, ok
            (datetime(2018, 1, 10), datetime(2018, 1, 5)),   # entregue antes da compra
        ],
        "purchase timestamp, delivered timestamp",
    )
    valid, invalid = validate(df, rules)
    assert valid.count() == 2
    assert invalid.count() == 1
