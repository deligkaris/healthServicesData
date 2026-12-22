import pytest
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from cms.transfers import TransferType


# ============================================================
# Helper to build minimal DataFrames with the inputs that
# add_dyadProportionTransfersIn reads (nodeInVol + dyadTransferVol).
# ============================================================

def _proportion_in_schema():
    return StructType([
        StructField("dyadTransferVol", IntegerType(), True),
        StructField("nodeInVol", IntegerType(), True),
    ])


def make_proportion_in_df(spark, rows):
    """rows: list of (dyadTransferVol, nodeInVol) tuples."""
    data = [{"dyadTransferVol": dv, "nodeInVol": nv} for dv, nv in rows]
    return spark.createDataFrame(data, schema=_proportion_in_schema())


# ============================================================
# Direct (unit-level) tests for add_dyadProportionTransfersIn
# ============================================================

class TestAddDyadProportionTransfersIn:

    def test_basic_ratio(self, spark):
        # 3 of 10 transfers in to B came from A -> 0.3
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(3, 10)])
        result = add_dyadProportionTransfersIn(df).collect()[0]
        assert result["dyadProportionTransfersIn"] == pytest.approx(0.3)

    def test_all_transfers_in_from_one_dyad(self, spark):
        # Every transfer ending in B came from A -> 1.0
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(5, 5)])
        result = add_dyadProportionTransfersIn(df).collect()[0]
        assert result["dyadProportionTransfersIn"] == pytest.approx(1.0)

    def test_single_transfer_in(self, spark):
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(1, 1)])
        result = add_dyadProportionTransfersIn(df).collect()[0]
        assert result["dyadProportionTransfersIn"] == pytest.approx(1.0)

    def test_node_in_vol_zero_returns_0(self, spark):
        # The .otherwise(0.) branch protects against divide-by-zero.
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(0, 0)])
        result = add_dyadProportionTransfersIn(df).collect()[0]
        assert result["dyadProportionTransfersIn"] == pytest.approx(0.0)

    def test_dyad_transfer_vol_zero_returns_0(self, spark):
        # 0 / nonzero -> 0.
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(0, 7)])
        result = add_dyadProportionTransfersIn(df).collect()[0]
        assert result["dyadProportionTransfersIn"] == pytest.approx(0.0)

    def test_result_in_unit_interval(self, spark):
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(1, 4), (2, 4), (4, 4)])
        results = [r["dyadProportionTransfersIn"] for r in add_dyadProportionTransfersIn(df).collect()]
        assert results == [pytest.approx(0.25), pytest.approx(0.5), pytest.approx(1.0)]
        for v in results:
            assert 0.0 <= v <= 1.0

    def test_multiple_rows_mixed(self, spark):
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [
            (3, 10),   # 0.3
            (5, 5),    # 1.0
            (0, 0),    # otherwise -> 0.
            (0, 7),    # 0.
            (1, 4),    # 0.25
        ])
        results = [r["dyadProportionTransfersIn"] for r in add_dyadProportionTransfersIn(df).collect()]
        assert results == [
            pytest.approx(0.3),
            pytest.approx(1.0),
            pytest.approx(0.0),
            pytest.approx(0.0),
            pytest.approx(0.25),
        ]

    def test_column_added(self, spark):
        from cms.transfers import add_dyadProportionTransfersIn
        df = make_proportion_in_df(spark, [(1, 2)])
        result_df = add_dyadProportionTransfersIn(df)
        assert "dyadProportionTransfersIn" in result_df.columns
        assert "dyadTransferVol" in result_df.columns
        assert "nodeInVol" in result_df.columns


# ============================================================
# End-to-end pipeline test: raw transfer rows -> upstream
# functions -> add_dyadProportionTransfersIn
# ============================================================

def _raw_transfers_schema():
    # NPIs are typed as IntegerType because add_dyad builds an F.array of
    # (fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR) which requires a common type
    # with the integer year column.
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("toTHRU_DT_YEAR", IntegerType(), True),
        StructField("fromCLAIMNO", StringType(), True),
        StructField("toCLAIMNO", StringType(), True),
    ])


def make_raw_transfers_df(spark, rows):
    """rows: list of (fromNPI, toNPI, fromYear, toYear, fromClaim, toClaim)."""
    data = [
        {"fromORGNPINM": f, "toORGNPINM": t, "fromTHRU_DT_YEAR": fy,
         "toTHRU_DT_YEAR": ty, "fromCLAIMNO": fc, "toCLAIMNO": tc}
        for f, t, fy, ty, fc, tc in rows
    ]
    return spark.createDataFrame(data, schema=_raw_transfers_schema())


class TestDyadProportionTransfersInPipeline:
    """Build a synthetic transfers DataFrame, run the upstream functions
    (add_node_volume_info, add_dyad, add_dyadTransferVol), and verify that
    add_dyadProportionTransfersIn yields (A->B transfers) / (all transfers ending in B)."""

    def test_pipeline_proportions(self, spark):
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersIn,
        )

        # NPIs: A=100, B=200, C=300, D=400.
        # Year 2020:
        #   A -> B (claim a1)        Node B in 2020 receives 3 transfers (from A, C, C)
        #   C -> B (claim c1)        Dyad A->B = 1  => 1/3
        #   C -> B (claim c2)        Dyad C->B = 2  => 2/3
        #   A -> D (claim a2)        Node D in 2020 receives 1 transfer; A->D = 1 => 1/1
        # Year 2021 (independent year so partitions don't bleed):
        #   A -> B (claim a3)        Node B in 2021 receives 1 transfer; A->B = 1 => 1/1
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (300, 200, 2020, 2020, "c1", "b2"),
            (300, 200, 2020, 2020, "c2", "b3"),
            (100, 400, 2020, 2020, "a2", "d1"),
            (100, 200, 2021, 2021, "a3", "b4"),
        ]
        df = make_raw_transfers_df(spark, rows)

        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersIn(df)

        # Map (fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, fromCLAIMNO) -> proportion
        out = {(r["fromORGNPINM"], r["toORGNPINM"], r["fromTHRU_DT_YEAR"], r["fromCLAIMNO"]):
               r["dyadProportionTransfersIn"] for r in df.collect()}

        assert out[(100, 200, 2020, "a1")] == pytest.approx(1.0 / 3.0)
        assert out[(300, 200, 2020, "c1")] == pytest.approx(2.0 / 3.0)
        assert out[(300, 200, 2020, "c2")] == pytest.approx(2.0 / 3.0)
        assert out[(100, 400, 2020, "a2")] == pytest.approx(1.0)
        # 2021 partition stays separate from 2020 even though A->B exists in both
        assert out[(100, 200, 2021, "a3")] == pytest.approx(1.0)

    def test_pipeline_all_values_in_unit_interval(self, spark):
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersIn,
        )
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (300, 200, 2020, 2020, "c1", "b2"),
            (300, 200, 2020, 2020, "c2", "b3"),
            (100, 400, 2020, 2020, "a2", "d1"),
        ]
        df = make_raw_transfers_df(spark, rows)
        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersIn(df)
        values = [r["dyadProportionTransfersIn"] for r in df.collect()]
        for v in values:
            assert 0.0 <= v <= 1.0

    def test_proportion_consistent_when_to_year_differs_from_from_year(self, spark):
        # Regression: nodeInVol keys on fromTHRU_DT_YEAR so the proportion is constant
        # within a dyad even when the to-stay discharges in a different calendar year.
        # Three A->B transfers, all with fromTHRU_DT_YEAR=2020 but spanning toTHRU_DT_YEARs
        # 2020, 2021, 2022 -- all three rows should see the same dyadProportionTransfersIn.
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersIn,
        )
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2021, "a2", "b2"),
            (100, 200, 2020, 2022, "a3", "b3"),
        ]
        df = make_raw_transfers_df(spark, rows)
        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersIn(df)
        values = {r["fromCLAIMNO"]: r["dyadProportionTransfersIn"] for r in df.collect()}
        assert values["a1"] == pytest.approx(1.0)
        assert values["a2"] == pytest.approx(1.0)
        assert values["a3"] == pytest.approx(1.0)


# ============================================================
# Helper to build minimal DataFrames with the inputs that
# add_dyadProportionTransfersOut reads (nodeOutVol + dyadTransferVol).
# ============================================================

def _proportion_out_schema():
    return StructType([
        StructField("dyadTransferVol", IntegerType(), True),
        StructField("nodeOutVol", IntegerType(), True),
    ])


def make_proportion_out_df(spark, rows):
    """rows: list of (dyadTransferVol, nodeOutVol) tuples."""
    data = [{"dyadTransferVol": dv, "nodeOutVol": nv} for dv, nv in rows]
    return spark.createDataFrame(data, schema=_proportion_out_schema())


# ============================================================
# Direct (unit-level) tests for add_dyadProportionTransfersOut
# ============================================================

class TestAddDyadProportionTransfersOut:

    def test_basic_ratio(self, spark):
        # 3 of 10 transfers out of A went to B -> 0.3
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(3, 10)])
        result = add_dyadProportionTransfersOut(df).collect()[0]
        assert result["dyadProportionTransfersOut"] == pytest.approx(0.3)

    def test_all_transfers_out_to_one_dyad(self, spark):
        # Every transfer out of A went to B -> 1.0
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(5, 5)])
        result = add_dyadProportionTransfersOut(df).collect()[0]
        assert result["dyadProportionTransfersOut"] == pytest.approx(1.0)

    def test_single_transfer_out(self, spark):
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(1, 1)])
        result = add_dyadProportionTransfersOut(df).collect()[0]
        assert result["dyadProportionTransfersOut"] == pytest.approx(1.0)

    def test_node_out_vol_zero_returns_0(self, spark):
        # The .otherwise(0.) branch protects against divide-by-zero.
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(0, 0)])
        result = add_dyadProportionTransfersOut(df).collect()[0]
        assert result["dyadProportionTransfersOut"] == pytest.approx(0.0)

    def test_dyad_transfer_vol_zero_returns_0(self, spark):
        # 0 / nonzero -> 0.
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(0, 7)])
        result = add_dyadProportionTransfersOut(df).collect()[0]
        assert result["dyadProportionTransfersOut"] == pytest.approx(0.0)

    def test_result_in_unit_interval(self, spark):
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(1, 4), (2, 4), (4, 4)])
        results = [r["dyadProportionTransfersOut"] for r in add_dyadProportionTransfersOut(df).collect()]
        assert results == [pytest.approx(0.25), pytest.approx(0.5), pytest.approx(1.0)]
        for v in results:
            assert 0.0 <= v <= 1.0

    def test_multiple_rows_mixed(self, spark):
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [
            (3, 10),   # 0.3
            (5, 5),    # 1.0
            (0, 0),    # otherwise -> 0.
            (0, 7),    # 0.
            (1, 4),    # 0.25
        ])
        results = [r["dyadProportionTransfersOut"] for r in add_dyadProportionTransfersOut(df).collect()]
        assert results == [
            pytest.approx(0.3),
            pytest.approx(1.0),
            pytest.approx(0.0),
            pytest.approx(0.0),
            pytest.approx(0.25),
        ]

    def test_column_added(self, spark):
        from cms.transfers import add_dyadProportionTransfersOut
        df = make_proportion_out_df(spark, [(1, 2)])
        result_df = add_dyadProportionTransfersOut(df)
        assert "dyadProportionTransfersOut" in result_df.columns
        assert "dyadTransferVol" in result_df.columns
        assert "nodeOutVol" in result_df.columns


# ============================================================
# End-to-end pipeline test: raw transfer rows -> upstream
# functions -> add_dyadProportionTransfersOut
# ============================================================

class TestDyadProportionTransfersOutPipeline:
    """Build a synthetic transfers DataFrame, run the upstream functions
    (add_node_volume_info, add_dyad, add_dyadTransferVol), and verify that
    add_dyadProportionTransfersOut yields (A->B transfers) / (all transfers out of A)."""

    def test_pipeline_proportions(self, spark):
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersOut,
        )

        # NPIs: A=100, B=200, C=300, D=400.
        # Year 2020:
        #   A -> B (claim a1)        Node A in 2020 sends 2 transfers (to B, to D)
        #   C -> B (claim c1)        Dyad A->B = 1  => 1/2
        #   C -> B (claim c2)        Node C in 2020 sends 2 transfers (both to B); C->B = 2 => 2/2 = 1.0
        #   A -> D (claim a2)        Dyad A->D = 1  => 1/2
        # Year 2021 (independent year so partitions don't bleed):
        #   A -> B (claim a3)        Node A in 2021 sends 1 transfer; A->B = 1 => 1/1
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (300, 200, 2020, 2020, "c1", "b2"),
            (300, 200, 2020, 2020, "c2", "b3"),
            (100, 400, 2020, 2020, "a2", "d1"),
            (100, 200, 2021, 2021, "a3", "b4"),
        ]
        df = make_raw_transfers_df(spark, rows)

        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersOut(df)

        out = {(r["fromORGNPINM"], r["toORGNPINM"], r["fromTHRU_DT_YEAR"], r["fromCLAIMNO"]):
               r["dyadProportionTransfersOut"] for r in df.collect()}

        assert out[(100, 200, 2020, "a1")] == pytest.approx(0.5)
        assert out[(300, 200, 2020, "c1")] == pytest.approx(1.0)
        assert out[(300, 200, 2020, "c2")] == pytest.approx(1.0)
        assert out[(100, 400, 2020, "a2")] == pytest.approx(0.5)
        # 2021 partition stays separate from 2020 even though A->B exists in both
        assert out[(100, 200, 2021, "a3")] == pytest.approx(1.0)

    def test_pipeline_all_values_in_unit_interval(self, spark):
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersOut,
        )
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (300, 200, 2020, 2020, "c1", "b2"),
            (300, 200, 2020, 2020, "c2", "b3"),
            (100, 400, 2020, 2020, "a2", "d1"),
        ]
        df = make_raw_transfers_df(spark, rows)
        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersOut(df)
        values = [r["dyadProportionTransfersOut"] for r in df.collect()]
        for v in values:
            assert 0.0 <= v <= 1.0

    def test_pipeline_proportions_out_of_a_sum_to_one(self, spark):
        # Sanity-check the semantic: for a given (from-node, year), the
        # dyad-level proportions should sum to 1 once duplicates within a
        # dyad are collapsed.
        from cms.transfers import (
            add_node_volume_info,
            add_dyad,
            add_dyadTransferVol,
            add_dyadProportionTransfersOut,
        )
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 400, 2020, 2020, "a2", "d1"),
            (100, 400, 2020, 2020, "a3", "d2"),
            (100, 500, 2020, 2020, "a4", "e1"),
        ]
        df = make_raw_transfers_df(spark, rows)
        df = add_node_volume_info(df)
        df = add_dyad(df)
        df = add_dyadTransferVol(df)
        df = add_dyadProportionTransfersOut(df)
        # Collapse to unique dyads for node A in 2020.
        unique = {(r["toORGNPINM"]): r["dyadProportionTransfersOut"]
                  for r in df.filter("fromORGNPINM = 100 AND fromTHRU_DT_YEAR = 2020").collect()}
        assert unique[200] == pytest.approx(0.25)  # 1/4 of A's transfers went to B
        assert unique[400] == pytest.approx(0.5)   # 2/4 went to D
        assert unique[500] == pytest.approx(0.25)  # 1/4 went to E
        assert sum(unique.values()) == pytest.approx(1.0)


# ============================================================
# End-to-end pipeline tests for add_nodeHhi
# ============================================================

def _run_hhi_pipeline(spark, rows):
    """Build a raw transfers DF, run all upstream functions needed by
    add_nodeHhi, and return the resulting DF."""
    from cms.transfers import (
        add_node_volume_info,
        add_dyad,
        add_dyadTransferVol,
        add_dyadProportionTransfersOut,
        add_nodeHhi,
    )
    df = make_raw_transfers_df(spark, rows)
    df = add_node_volume_info(df)
    df = add_dyad(df)
    df = add_dyadTransferVol(df)
    df = add_dyadProportionTransfersOut(df)
    df = add_nodeHhi(df)
    return df


def _with_node_priors(df):
    """Runs add_node_volume_info and the dyad columns add_nodeHhi needs, then add_nodeHhi and
    add_node_prior_info, so the node columns and their priors are all present."""
    from cms.transfers import (
        add_node_volume_info,
        add_dyad,
        add_dyadTransferVol,
        add_dyadProportionTransfersOut,
        add_nodeHhi,
        add_node_prior_info,
    )
    df = add_node_volume_info(df)
    df = add_dyad(df)
    df = add_dyadTransferVol(df)
    df = add_dyadProportionTransfersOut(df)
    df = add_nodeHhi(df)
    return add_node_prior_info(df)


def _with_dyad_priors(df):
    """Runs add_node_volume_info, add_dyad_info, add_nodeHhi, add_node_prior_info and
    add_dyad_prior_info, the order add_node_and_dyad_info uses, without the node columns
    that need more input columns (add_node_from_to_info, add_node_revenue_info)."""
    from cms.transfers import (
        add_node_volume_info,
        add_dyad_info,
        add_nodeHhi,
        add_node_prior_info,
        add_dyad_prior_info,
    )
    df = add_node_volume_info(df)
    df = add_dyad_info(df)
    df = add_nodeHhi(df)
    df = add_node_prior_info(df)
    return add_dyad_prior_info(df)


def _run_hhi_info_pipeline(spark, rows):
    """Like _run_hhi_pipeline but also runs add_node_prior_info so both nodeHhi and
    nodeHhiPrior are present."""
    return _with_node_priors(make_raw_transfers_df(spark, rows))


def _hhi_for(df, from_npi, year):
    """Return the unique nodeHhi for (from_npi, year). Asserts that all rows
    for this (node, year) carry the same HHI value."""
    rows = df.filter((df.fromORGNPINM == from_npi) & (df.fromTHRU_DT_YEAR == year)).collect()
    assert len(rows) > 0, f"no rows for {from_npi} in {year}"
    values = {r["nodeHhi"] for r in rows}
    assert len(values) == 1, f"nodeHhi differs across rows for {from_npi} in {year}: {values}"
    return next(iter(values))


class TestAddNodeHhi:

    def test_single_destination_returns_1(self, spark):
        # All of A's transfers in 2020 go to B -> HHI = 1.0
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(1.0)

    def test_evenly_distributed_three_destinations(self, spark):
        # A -> B, A -> C, A -> D (1 each) -> each prop = 1/3 -> HHI = 3 * (1/3)^2 = 1/3
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 400, 2020, 2020, "a3", "d1"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(1.0 / 3.0)

    def test_concentrated_two_destinations(self, spark):
        # A -> B (3), A -> C (1) -> props 0.75, 0.25 -> HHI = 0.5625 + 0.0625 = 0.625
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 300, 2020, 2020, "a4", "c1"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(0.625)

    def test_duplicate_dyad_rows_not_double_counted(self, spark):
        # 4 transfers A -> B in 2020 -> dyadProportionTransfersOut = 1.0 on every row.
        # Without row_number dedup, HHI would be 4 * 1.0^2 = 4.0; with dedup it is 1.0.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 200, 2020, 2020, "a4", "b4"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(1.0)

    def test_year_partitions_are_independent(self, spark):
        # 2020: A -> B (1), A -> C (1) -> HHI = 0.5
        # 2021: all A transfers go to B -> HHI = 1.0
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
            (100, 200, 2021, 2021, "a4", "b3"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(0.5)
        assert _hhi_for(df, 100, 2021) == pytest.approx(1.0)

    def test_multiple_source_nodes_independent(self, spark):
        # A: 2 destinations evenly (HHI = 0.5)
        # C: all to B (HHI = 1.0)
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (300, 200, 2020, 2020, "c2", "b2"),
            (300, 200, 2020, 2020, "c3", "b3"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(0.5)
        assert _hhi_for(df, 300, 2020) == pytest.approx(1.0)

    def test_hhi_in_unit_interval(self, spark):
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 300, 2020, 2020, "a3", "c1"),
            (100, 400, 2020, 2020, "a4", "d1"),
            (100, 500, 2020, 2020, "a5", "e1"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        values = [r["nodeHhi"] for r in df.collect()]
        for v in values:
            assert 0.0 < v <= 1.0

    def test_hhi_lower_bound_one_over_n(self, spark):
        # 5 destinations, 1 transfer each -> HHI = 5 * (1/5)^2 = 1/5
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 400, 2020, 2020, "a3", "d1"),
            (100, 500, 2020, 2020, "a4", "e1"),
            (100, 600, 2020, 2020, "a5", "f1"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(0.2)

    def test_column_added_and_intermediates_dropped(self, spark):
        rows = [(100, 200, 2020, 2020, "a1", "b1")]
        df = _run_hhi_pipeline(spark, rows)
        assert "nodeHhi" in df.columns
        # add_nodeHhi drops these intermediate columns.
        assert "dyadRowNumber" not in df.columns
        assert "dyadProportionTransfersOutSquared" not in df.columns


# ============================================================
# End-to-end pipeline tests for add_dyadTransferVol
# ============================================================

def _run_dyad_vol_pipeline(spark, rows):
    """Build a raw transfers DF, run add_dyad and add_dyadTransferVol."""
    from cms.transfers import add_dyad, add_dyadTransferVol
    df = make_raw_transfers_df(spark, rows)
    df = add_dyad(df)
    df = add_dyadTransferVol(df)
    return df


def _vol_for(df, from_npi, to_npi, year):
    """Return the unique dyadTransferVol for (from_npi, to_npi, year).
    Asserts all rows in the dyad carry the same volume."""
    sub = df.filter((df.fromORGNPINM == from_npi) &
                    (df.toORGNPINM == to_npi) &
                    (df.fromTHRU_DT_YEAR == year)).collect()
    assert len(sub) > 0, f"no rows for {from_npi}->{to_npi} in {year}"
    values = {r["dyadTransferVol"] for r in sub}
    assert len(values) == 1, f"dyadTransferVol differs across rows for {from_npi}->{to_npi} in {year}: {values}"
    return next(iter(values))


class TestAddDyadTransferVol:

    def test_single_transfer_returns_1(self, spark):
        rows = [(100, 200, 2020, 2020, "a1", "b1")]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert _vol_for(df, 100, 200, 2020) == 1

    def test_counts_all_transfers_in_dyad(self, spark):
        # 4 A->B transfers in 2020 -> dyadTransferVol = 4 on every row
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 200, 2020, 2020, "a4", "b4"),
        ]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert _vol_for(df, 100, 200, 2020) == 4

    def test_value_broadcast_to_every_row(self, spark):
        # Window function (not aggregate): every row of the dyad carries the count.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
        ]
        df = _run_dyad_vol_pipeline(spark, rows)
        vols = [r["dyadTransferVol"] for r in df.collect()]
        assert vols == [3, 3, 3]

    def test_different_dyads_counted_independently(self, spark):
        # A->B: 3 transfers; A->C: 1 transfer; C->B: 2 transfers (all 2020)
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 300, 2020, 2020, "a4", "c1"),
            (300, 200, 2020, 2020, "c2", "b4"),
            (300, 200, 2020, 2020, "c3", "b5"),
        ]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert _vol_for(df, 100, 200, 2020) == 3
        assert _vol_for(df, 100, 300, 2020) == 1
        assert _vol_for(df, 300, 200, 2020) == 2

    def test_same_pair_different_years_counted_separately(self, spark):
        # A->B in 2020 (2 transfers) and A->B in 2021 (3 transfers) are distinct dyads
        # because add_dyad encodes the year in the dyad array.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2021, 2021, "a3", "b3"),
            (100, 200, 2021, 2021, "a4", "b4"),
            (100, 200, 2021, 2021, "a5", "b5"),
        ]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert _vol_for(df, 100, 200, 2020) == 2
        assert _vol_for(df, 100, 200, 2021) == 3

    def test_reverse_direction_is_distinct_dyad(self, spark):
        # A->B and B->A are different dyads (dyad is ordered).
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (200, 100, 2020, 2020, "b2", "a2"),
            (200, 100, 2020, 2020, "b3", "a3"),
        ]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert _vol_for(df, 100, 200, 2020) == 1
        assert _vol_for(df, 200, 100, 2020) == 2

    def test_column_added(self, spark):
        rows = [(100, 200, 2020, 2020, "a1", "b1")]
        df = _run_dyad_vol_pipeline(spark, rows)
        assert "dyadTransferVol" in df.columns
        assert "dyad" in df.columns
        assert "fromCLAIMNO" in df.columns


# ============================================================
# Helper for transfer-flag tests (add_transfertpa / ct / mri /
# nihss / nihssGroup). These functions take an already-joined
# transfers DF with prefixed columns.
# ============================================================

def make_two_flag_df(spark, rows, from_col, to_col):
    """rows: list of (from_value, to_value) tuples."""
    schema = StructType([
        StructField(from_col, IntegerType(), True),
        StructField(to_col, IntegerType(), True),
    ])
    data = [{from_col: f, to_col: t} for f, t in rows]
    return spark.createDataFrame(data, schema=schema)


class TestAddTransfertpa:

    def test_either_side_one_returns_1(self, spark):
        from cms.transfers import add_transfertpa
        df = make_two_flag_df(spark, [(1, 0), (0, 1), (1, 1)], "fromtpa", "totpa")
        results = [r["transfertpa"] for r in add_transfertpa(df).collect()]
        assert results == [1, 1, 1]

    def test_both_zero_returns_0(self, spark):
        from cms.transfers import add_transfertpa
        df = make_two_flag_df(spark, [(0, 0)], "fromtpa", "totpa")
        assert add_transfertpa(df).collect()[0]["transfertpa"] == 0

    def test_null_treated_as_not_one(self, spark):
        # NULL OR 0 -> falls through to .otherwise(0)
        from cms.transfers import add_transfertpa
        df = make_two_flag_df(spark, [(None, 0), (0, None), (None, None)], "fromtpa", "totpa")
        results = [r["transfertpa"] for r in add_transfertpa(df).collect()]
        assert results == [0, 0, 0]

    def test_column_added(self, spark):
        from cms.transfers import add_transfertpa
        df = make_two_flag_df(spark, [(1, 0)], "fromtpa", "totpa")
        result_df = add_transfertpa(df)
        assert "transfertpa" in result_df.columns


class TestAddTransferct:

    def test_either_side_one_returns_1(self, spark):
        from cms.transfers import add_transferct
        df = make_two_flag_df(spark, [(1, 0), (0, 1), (1, 1)], "fromct", "toct")
        results = [r["transferct"] for r in add_transferct(df).collect()]
        assert results == [1, 1, 1]

    def test_both_zero_returns_0(self, spark):
        from cms.transfers import add_transferct
        df = make_two_flag_df(spark, [(0, 0)], "fromct", "toct")
        assert add_transferct(df).collect()[0]["transferct"] == 0

    def test_column_added(self, spark):
        from cms.transfers import add_transferct
        df = make_two_flag_df(spark, [(1, 0)], "fromct", "toct")
        assert "transferct" in add_transferct(df).columns


class TestAddTransfermri:

    def test_either_side_one_returns_1(self, spark):
        from cms.transfers import add_transfermri
        df = make_two_flag_df(spark, [(1, 0), (0, 1), (1, 1)], "frommri", "tomri")
        results = [r["transfermri"] for r in add_transfermri(df).collect()]
        assert results == [1, 1, 1]

    def test_both_zero_returns_0(self, spark):
        from cms.transfers import add_transfermri
        df = make_two_flag_df(spark, [(0, 0)], "frommri", "tomri")
        assert add_transfermri(df).collect()[0]["transfermri"] == 0

    def test_column_added(self, spark):
        from cms.transfers import add_transfermri
        df = make_two_flag_df(spark, [(0, 1)], "frommri", "tomri")
        assert "transfermri" in add_transfermri(df).columns


class TestAddTransferEvtOrTpa:

    def test_either_side_one_returns_1(self, spark):
        # toevt==1 OR transfertpa==1 -> 1
        from cms.transfers import add_transferEvtOrTpa
        df = make_two_flag_df(spark, [(1, 0), (0, 1), (1, 1)], "toevt", "transfertpa")
        results = [r["transferEvtOrTpa"] for r in add_transferEvtOrTpa(df).collect()]
        assert results == [1, 1, 1]

    def test_both_zero_returns_0(self, spark):
        from cms.transfers import add_transferEvtOrTpa
        df = make_two_flag_df(spark, [(0, 0)], "toevt", "transfertpa")
        assert add_transferEvtOrTpa(df).collect()[0]["transferEvtOrTpa"] == 0

    def test_null_treated_as_not_one(self, spark):
        # NULL OR 0 -> falls through to .otherwise(0)
        from cms.transfers import add_transferEvtOrTpa
        df = make_two_flag_df(spark, [(None, 0), (0, None), (None, None)], "toevt", "transfertpa")
        results = [r["transferEvtOrTpa"] for r in add_transferEvtOrTpa(df).collect()]
        assert results == [0, 0, 0]

    def test_column_added(self, spark):
        from cms.transfers import add_transferEvtOrTpa
        df = make_two_flag_df(spark, [(1, 0)], "toevt", "transfertpa")
        assert "transferEvtOrTpa" in add_transferEvtOrTpa(df).columns


# (toevt, transfertpa) combinations, nulls included; a null counts as not received.
_TREATMENT_ROWS = [(0, 0), (1, 0), (0, 1), (1, 1), (None, 0), (0, None), (None, None), (1, None), (None, 1)]


def _treatment_group_flags(spark, function, column):
    df = make_two_flag_df(spark, _TREATMENT_ROWS, "toevt", "transfertpa")
    return [r[column] for r in function(df).collect()]


class TestTreatmentGroupFlags:

    def test_tpa_only(self, spark):
        from cms.transfers import add_transferTpaOnly
        assert _treatment_group_flags(spark, add_transferTpaOnly, "transferTpaOnly") == [0, 0, 1, 0, 0, 0, 0, 0, 1]

    def test_evt_only(self, spark):
        from cms.transfers import add_transferEvtOnly
        assert _treatment_group_flags(spark, add_transferEvtOnly, "transferEvtOnly") == [0, 1, 0, 0, 0, 0, 0, 1, 0]

    def test_evt_and_tpa(self, spark):
        from cms.transfers import add_transferEvtAndTpa
        assert _treatment_group_flags(spark, add_transferEvtAndTpa, "transferEvtAndTpa") == [0, 0, 0, 1, 0, 0, 0, 0, 0]

    def test_no_evt_nor_tpa(self, spark):
        from cms.transfers import add_transferNoEvtNorTpa
        assert _treatment_group_flags(spark, add_transferNoEvtNorTpa, "transferNoEvtNorTpa") == [1, 0, 0, 0, 1, 1, 1, 0, 0]

    def test_groups_partition_and_complement_evt_or_tpa(self, spark):
        # exactly one group per row, and neither == 1 - transferEvtOrTpa, nulls included
        from cms.transfers import (add_transferEvtOrTpa, add_transferTpaOnly, add_transferEvtOnly,
                                   add_transferEvtAndTpa, add_transferNoEvtNorTpa)
        df = make_two_flag_df(spark, _TREATMENT_ROWS, "toevt", "transfertpa")
        for f in (add_transferEvtOrTpa, add_transferTpaOnly, add_transferEvtOnly, add_transferEvtAndTpa, add_transferNoEvtNorTpa):
            df = f(df)
        for r in df.collect():
            assert r["transferTpaOnly"] + r["transferEvtOnly"] + r["transferEvtAndTpa"] + r["transferNoEvtNorTpa"] == 1
            assert r["transferNoEvtNorTpa"] == 1 - r["transferEvtOrTpa"]


class TestAddTransferType:

    def test_column_added(self, spark):
        from cms.transfers import add_transferType, TransferType
        df = spark.createDataFrame([{"x": 1}])
        assert "transferType" in add_transferType(df, TransferType.edToInpatient).columns

    def test_stamps_code_on_every_row(self, spark):
        from cms.transfers import add_transferType, TransferType
        df = spark.createDataFrame([{"x": 1}, {"x": 2}, {"x": 3}])
        out = add_transferType(df, TransferType.edToInpatient).collect()
        assert [r["transferType"] for r in out] == [1, 1, 1]

    def test_inpatient_code_is_two(self, spark):
        from cms.transfers import add_transferType, TransferType
        df = spark.createDataFrame([{"x": 1}])
        assert add_transferType(df, TransferType.inpatientToInpatient).collect()[0]["transferType"] == 2

    def test_stored_as_plain_int_not_enum(self, spark):
        # The IntEnum member must land as a Spark integer, not an enum object.
        from cms.transfers import add_transferType, TransferType
        df = spark.createDataFrame([{"x": 1}])
        v = add_transferType(df, TransferType.edToInpatient).collect()[0]["transferType"]
        assert v == 1 and type(v) is int


class TestGetUnion:

    def test_matches_columns_by_name_and_nulls_missing_ones(self, spark):
        from cms.transfers import get_union
        ed = spark.createDataFrame([(1, 10, "a")], "transferType int, fromCLAIMNO int, fromED string")
        ip = spark.createDataFrame([(20, 2, 5)], "fromCLAIMNO int, transferType int, fromADMSN_DT_DAY int")
        rows = {r["transferType"]: r.asDict() for r in get_union(ed, ip).collect()}
        assert rows[1] == {"transferType": 1, "fromCLAIMNO": 10, "fromED": "a", "fromADMSN_DT_DAY": None}
        assert rows[2] == {"transferType": 2, "fromCLAIMNO": 20, "fromED": None, "fromADMSN_DT_DAY": 5}

    def test_keeps_every_row_of_every_set(self, spark):
        from cms.transfers import get_union
        sets = [spark.createDataFrame([(t, c) for c in range(t)], "transferType int, fromCLAIMNO int") for t in (1, 2, 3)]
        assert get_union(*sets).count() == 6


class TestAddTransfernihss:

    def test_from_null_falls_back_to_to(self, spark):
        from cms.transfers import add_transfernihss
        df = make_two_flag_df(spark, [(None, 12)], "fromnihss", "tonihss")
        assert add_transfernihss(df).collect()[0]["transfernihss"] == 12

    def test_from_non_null_wins_over_to(self, spark):
        # When fromnihss is present we keep it even if tonihss differs.
        from cms.transfers import add_transfernihss
        df = make_two_flag_df(spark, [(5, 20)], "fromnihss", "tonihss")
        assert add_transfernihss(df).collect()[0]["transfernihss"] == 5

    def test_both_null_returns_null(self, spark):
        from cms.transfers import add_transfernihss
        df = make_two_flag_df(spark, [(None, None)], "fromnihss", "tonihss")
        assert add_transfernihss(df).collect()[0]["transfernihss"] is None

    def test_from_zero_is_preserved(self, spark):
        # 0 is non-null, so the .otherwise branch keeps the fromnihss value
        # rather than reading tonihss.
        from cms.transfers import add_transfernihss
        df = make_two_flag_df(spark, [(0, 30)], "fromnihss", "tonihss")
        assert add_transfernihss(df).collect()[0]["transfernihss"] == 0


class TestAddTransfernihssGroup:

    def test_from_null_falls_back_to_to(self, spark):
        from cms.transfers import add_transfernihssGroup
        df = make_two_flag_df(spark, [(None, 2)], "fromnihssGroup", "tonihssGroup")
        assert add_transfernihssGroup(df).collect()[0]["transfernihssGroup"] == 2

    def test_from_non_null_wins(self, spark):
        from cms.transfers import add_transfernihssGroup
        df = make_two_flag_df(spark, [(1, 4)], "fromnihssGroup", "tonihssGroup")
        assert add_transfernihssGroup(df).collect()[0]["transfernihssGroup"] == 1

    def test_both_null(self, spark):
        from cms.transfers import add_transfernihssGroup
        df = make_two_flag_df(spark, [(None, None)], "fromnihssGroup", "tonihssGroup")
        assert add_transfernihssGroup(df).collect()[0]["transfernihssGroup"] is None


# ============================================================
# Tests for add_firstTransfer — first transfer per beneficiary,
# defined by the minimum fromTHRU_DT_DAY over a fromDSYSRTKY window.
# ============================================================

def _first_transfer_schema():
    return StructType([
        StructField("fromDSYSRTKY", IntegerType(), True),
        StructField("fromTHRU_DT_DAY", IntegerType(), True),
        StructField("fromCLAIMNO", StringType(), True),
    ])


def make_first_transfer_df(spark, rows):
    """rows: list of (fromDSYSRTKY, fromTHRU_DT_DAY, fromCLAIMNO) tuples."""
    data = [{"fromDSYSRTKY": d, "fromTHRU_DT_DAY": t, "fromCLAIMNO": c} for d, t, c in rows]
    return spark.createDataFrame(data, schema=_first_transfer_schema())


class TestAddFirstTransfer:

    def test_single_transfer_is_first(self, spark):
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_df(spark, [(1, 100, "a1")])
        assert add_firstTransfer(df).collect()[0]["firstTransfer"] == 1

    def test_earliest_thru_dt_marked_first(self, spark):
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_df(spark, [
            (1, 100, "a1"),
            (1, 200, "a2"),
            (1, 300, "a3"),
        ])
        out = {r["fromCLAIMNO"]: r["firstTransfer"] for r in add_firstTransfer(df).collect()}
        assert out == {"a1": 1, "a2": 0, "a3": 0}

    def test_per_beneficiary_independence(self, spark):
        # Two beneficiaries; each gets their own "first transfer" mark.
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_df(spark, [
            (1, 200, "a1"),
            (1, 300, "a2"),
            (2, 50,  "b1"),
            (2, 60,  "b2"),
        ])
        out = {r["fromCLAIMNO"]: r["firstTransfer"] for r in add_firstTransfer(df).collect()}
        assert out == {"a1": 1, "a2": 0, "b1": 1, "b2": 0}

    def test_ties_both_marked_first(self, spark):
        # Two transfers on the same earliest day -> both equal the min, both are 1.
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_df(spark, [
            (1, 100, "a1"),
            (1, 100, "a2"),
            (1, 200, "a3"),
        ])
        out = {r["fromCLAIMNO"]: r["firstTransfer"] for r in add_firstTransfer(df).collect()}
        assert out == {"a1": 1, "a2": 1, "a3": 0}


def make_first_transfer_year_df(spark, rows):
    """rows: list of (fromDSYSRTKY, fromTHRU_DT_DAY, fromCLAIMNO, fromTHRU_DT_YEAR) tuples."""
    schema = StructType(_first_transfer_schema().fields + [StructField("fromTHRU_DT_YEAR", IntegerType(), True)])
    data = [{"fromDSYSRTKY": d, "fromTHRU_DT_DAY": t, "fromCLAIMNO": c, "fromTHRU_DT_YEAR": y} for d, t, c, y in rows]
    return spark.createDataFrame(data, schema=schema)


class TestAddFirstTransferAfterYear:

    def test_counts_through_after_year(self, spark):
        # a1 through 2016 is before the events, a2 is the first through 2017
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_year_df(spark, [
            (1, 100, "a1", 2016),
            (1, 400, "a2", 2017),
            (1, 500, "a3", 2017),
        ])
        out = {r["fromCLAIMNO"]: r["firstTransfer"] for r in add_firstTransfer(df, afterYear=2016).collect()}
        assert out == {"a1": 0, "a2": 1, "a3": 0}

    def test_no_transfer_after_year_is_0(self, spark):
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_year_df(spark, [(1, 100, "a1", 2016)])
        assert add_firstTransfer(df, afterYear=2016).collect()[0]["firstTransfer"] == 0

    def test_no_after_year_unchanged(self, spark):
        from cms.transfers import add_firstTransfer
        df = make_first_transfer_year_df(spark, [(1, 100, "a1", 2016), (1, 500, "a2", 2017)])
        out = {r["fromCLAIMNO"]: r["firstTransfer"] for r in add_firstTransfer(df).collect()}
        assert out == {"a1": 1, "a2": 0}


# ============================================================
# Helper for closest-claim / clean-transfers / get_clean_transfers
# tests. These functions operate on a DF that already has from*
# and to* prefixed columns (i.e. after the join in get_transfers).
# ============================================================

def _closest_schema():
    return StructType([
        StructField("fromDSYSRTKY", IntegerType(), True),
        StructField("fromCLAIMNO", StringType(), True),
        StructField("fromTHRU_DT_DAY", IntegerType(), True),
        StructField("toCLAIMNO", StringType(), True),
        StructField("toADMSN_DT_DAY", IntegerType(), True),
    ])


def make_closest_df(spark, rows):
    """rows: list of (fromDSYSRTKY, fromCLAIMNO, fromTHRU_DT_DAY, toCLAIMNO, toADMSN_DT_DAY)."""
    data = [
        {"fromDSYSRTKY": d, "fromCLAIMNO": fc, "fromTHRU_DT_DAY": ft, "toCLAIMNO": tc, "toADMSN_DT_DAY": ta}
        for d, fc, ft, tc, ta in rows
    ]
    return spark.createDataFrame(data, schema=_closest_schema())


class TestGetClosestToClaim:

    def test_keeps_only_earliest_to_admission(self, spark):
        # One from-claim joined to three to-claims: the earliest toADMSN_DT_DAY survives.
        from cms.transfers import get_closest_to_claim
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 101),
            (1, "f1", 100, "t2", 110),
            (1, "f1", 100, "t3", 120),
        ])
        kept = {r["toCLAIMNO"] for r in get_closest_to_claim(df).collect()}
        assert kept == {"t1"}

    def test_ties_keep_all_tied_rows(self, spark):
        # Two to-claims share the earliest toADMSN_DT_DAY; both are kept.
        from cms.transfers import get_closest_to_claim
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 101),
            (1, "f1", 100, "t2", 101),
            (1, "f1", 100, "t3", 110),
        ])
        kept = {r["toCLAIMNO"] for r in get_closest_to_claim(df).collect()}
        assert kept == {"t1", "t2"}

    def test_partition_independent_per_from_claim(self, spark):
        # Two from-claims with their own to-claims — each picks its own earliest.
        from cms.transfers import get_closest_to_claim
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 105),
            (1, "f1", 100, "t2", 101),
            (2, "f2", 200, "t3", 210),
            (2, "f2", 200, "t4", 215),
        ])
        kept = {r["fromCLAIMNO"]: r["toCLAIMNO"] for r in get_closest_to_claim(df).collect()}
        assert kept == {"f1": "t2", "f2": "t3"}

    def test_helper_column_dropped(self, spark):
        from cms.transfers import get_closest_to_claim
        df = make_closest_df(spark, [(1, "f1", 100, "t1", 101)])
        result = get_closest_to_claim(df)
        assert "isClosestToClaim" not in result.columns


class TestGetClosestFromClaim:

    def test_keeps_only_latest_from_through(self, spark):
        # One to-claim joined to three from-claims: latest fromTHRU_DT_DAY survives.
        from cms.transfers import get_closest_from_claim
        df = make_closest_df(spark, [
            (1, "f1", 90,  "t1", 101),
            (1, "f2", 100, "t1", 101),
            (1, "f3", 80,  "t1", 101),
        ])
        kept = {r["fromCLAIMNO"] for r in get_closest_from_claim(df).collect()}
        assert kept == {"f2"}

    def test_ties_keep_all_tied_rows(self, spark):
        from cms.transfers import get_closest_from_claim
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 101),
            (1, "f2", 100, "t1", 101),
            (1, "f3", 90,  "t1", 101),
        ])
        kept = {r["fromCLAIMNO"] for r in get_closest_from_claim(df).collect()}
        assert kept == {"f1", "f2"}

    def test_helper_column_dropped(self, spark):
        from cms.transfers import get_closest_from_claim
        df = make_closest_df(spark, [(1, "f1", 100, "t1", 101)])
        result = get_closest_from_claim(df)
        assert "isClosestFromClaim" not in result.columns


class TestRemoveUncertainTransfers:

    def test_drops_one_to_many_in_either_direction(self, spark):
        # f1 has 2 to-claims (uncertain). f2 has 1 to-claim but t-claim has 2 from-claims (uncertain).
        # f3 -> t3 is a clean 1:1 transfer and should survive.
        from cms.transfers import remove_uncertain_transfers
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 101),
            (1, "f1", 100, "t2", 101),
            (1, "f2", 100, "t3", 110),
            (1, "f4", 100, "t3", 110),
            (1, "f3", 200, "t4", 210),
        ])
        survivors = {(r["fromCLAIMNO"], r["toCLAIMNO"]) for r in remove_uncertain_transfers(df).collect()}
        assert survivors == {("f3", "t4")}

    def test_clean_pairs_all_kept(self, spark):
        from cms.transfers import remove_uncertain_transfers
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 110),
            (1, "f2", 200, "t2", 210),
        ])
        survivors = {(r["fromCLAIMNO"], r["toCLAIMNO"]) for r in remove_uncertain_transfers(df).collect()}
        assert survivors == {("f1", "t1"), ("f2", "t2")}

    def test_helper_columns_dropped(self, spark):
        from cms.transfers import remove_uncertain_transfers
        df = make_closest_df(spark, [(1, "f1", 100, "t1", 110)])
        result = remove_uncertain_transfers(df)
        assert "numberOfToClaimsForFromClaim" not in result.columns
        assert "numberOfFromClaimsForToClaim" not in result.columns


class TestGetCleanTransfers:

    def test_combines_closest_and_uncertain_filters(self, spark):
        # f1 joins to t1 (admit=101) and t2 (admit=110) -> closest=t1
        # Independently t1 is also joined to from-claim f9 with later fromTHRU_DT_DAY=105
        # -> closest from = f9; remove_uncertain then drops the f1->t1 row because
        # t1 still has two candidate from-claims after closest filtering.
        # Net: only the clean f3->t4 pair survives.
        from cms.transfers import get_clean_transfers
        df = make_closest_df(spark, [
            (1, "f1", 100, "t1", 101),
            (1, "f1", 100, "t2", 110),
            (1, "f9", 105, "t1", 101),
            (1, "f3", 200, "t4", 210),
        ])
        survivors = {(r["fromCLAIMNO"], r["toCLAIMNO"]) for r in get_clean_transfers(df).collect()}
        assert survivors == {("f9", "t1"), ("f3", "t4")}

    def test_helper_columns_dropped(self, spark):
        from cms.transfers import get_clean_transfers
        df = make_closest_df(spark, [(1, "f1", 100, "t1", 110)])
        result = get_clean_transfers(df)
        for c in ("isClosestToClaim", "isClosestFromClaim",
                  "numberOfToClaimsForFromClaim", "numberOfFromClaimsForToClaim"):
            assert c not in result.columns


# ============================================================
# Tests for add_dyad (column construction).
# ============================================================

class TestAddDyad:

    def test_dyad_array_structure(self, spark):
        from cms.transfers import add_dyad
        df = make_raw_transfers_df(spark, [(100, 200, 2020, 2020, "a1", "b1")])
        row = add_dyad(df).collect()[0]
        assert row["dyad"] == [100, 200, 2020]

    def test_same_pair_different_year_distinct(self, spark):
        from cms.transfers import add_dyad
        df = make_raw_transfers_df(spark, [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2021, 2021, "a2", "b2"),
        ])
        dyads = [tuple(r["dyad"]) for r in add_dyad(df).collect()]
        assert (100, 200, 2020) in dyads
        assert (100, 200, 2021) in dyads
        assert dyads[0] != dyads[1]

    def test_reverse_pair_distinct(self, spark):
        # add_dyad is direction-aware: A->B and B->A produce different dyad arrays.
        from cms.transfers import add_dyad
        df = make_raw_transfers_df(spark, [
            (100, 200, 2020, 2020, "a1", "b1"),
            (200, 100, 2020, 2020, "b2", "a2"),
        ])
        dyads = [tuple(r["dyad"]) for r in add_dyad(df).collect()]
        assert (100, 200, 2020) in dyads
        assert (200, 100, 2020) in dyads


# ============================================================
# Tests for add_node_volume_info — counts of transfers out of
# fromORGNPINM and in to toORGNPINM, partitioned by year.
# ============================================================

class TestAddNodeVolumeInfo:

    def test_single_node_pair(self, spark):
        from cms.transfers import add_node_volume_info
        df = make_raw_transfers_df(spark, [(100, 200, 2020, 2020, "a1", "b1")])
        row = add_node_volume_info(df).collect()[0]
        assert row["nodeOutVol"] == 1
        assert row["nodeInVol"] == 1

    def test_out_and_in_volumes_independent(self, spark):
        # Node A in 2020 sends 3 transfers (out=3). Node B in 2020 receives 2 (from A and C).
        from cms.transfers import add_node_volume_info
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),  # A->B
            (100, 300, 2020, 2020, "a2", "c1"),  # A->C
            (100, 400, 2020, 2020, "a3", "d1"),  # A->D
            (500, 200, 2020, 2020, "e1", "b2"),  # E->B
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {(r["fromCLAIMNO"]): (r["nodeOutVol"], r["nodeInVol"])
               for r in add_node_volume_info(df).collect()}
        # Every row from A in 2020 sees nodeOutVol=3
        assert out["a1"][0] == 3
        assert out["a2"][0] == 3
        assert out["a3"][0] == 3
        # nodeInVol per row depends on the destination node
        assert out["a1"][1] == 2  # B receives 2
        assert out["a2"][1] == 1  # C receives 1
        assert out["a3"][1] == 1  # D receives 1
        assert out["e1"][1] == 2  # B receives 2

    def test_year_partitions_independent(self, spark):
        from cms.transfers import add_node_volume_info
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2021, 2021, "a3", "b3"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: (r["nodeOutVol"], r["nodeInVol"])
               for r in add_node_volume_info(df).collect()}
        assert out["a1"] == (2, 2)
        assert out["a2"] == (2, 2)
        assert out["a3"] == (1, 1)

    def test_nodeOutVolPrior_carries_prior_year_value(self, spark):
        # A sends 2 transfers in 2020 and 1 in 2021 -> the 2021 rows see nodeOutVolPrior=2,
        # and 2020 (A's first observed year) stays null.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: r["nodeOutVolPrior"] for r in _with_node_priors(df).collect()}
        assert out["a1"] is None
        assert out["a2"] is None
        assert out["a3"] == 2

    def test_nodeOutVolPrior_gap_year_is_zero(self, spark):
        # A sends transfers in 2020 and 2022 but none in 2021: the 2022 rows must see
        # nodeOutVolPrior=0 (a true zero out volume), not the 2020 value.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2022, 2022, "a2", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: r["nodeOutVolPrior"] for r in _with_node_priors(df).collect()}
        assert out["a1"] is None
        assert out["a2"] == 0

    def test_nodeOutVolPrior_per_provider(self, spark):
        # The lag is keyed on fromORGNPINM: A's prior must not leak into E's rows.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (500, 200, 2020, 2020, "e1", "b2"),
            (100, 200, 2021, 2021, "a3", "b3"),
            (500, 200, 2021, 2021, "e2", "b4"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: r["nodeOutVolPrior"] for r in _with_node_priors(df).collect()}
        assert out["a3"] == 2  # A sent 2 in 2020
        assert out["e2"] == 1  # E sent 1 in 2020

    def test_nodeInVolPrior_carries_prior_year_value(self, spark):
        # B receives 2 transfers in 2020 and 1 in 2021 -> the 2021 rows see nodeInVolPrior=2,
        # and 2020 (B's first observed year) stays null.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (500, 200, 2020, 2020, "e1", "b2"),
            (100, 200, 2021, 2021, "a2", "b3"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: r["nodeInVolPrior"] for r in _with_node_priors(df).collect()}
        assert out["a1"] is None
        assert out["e1"] is None
        assert out["a2"] == 2

    def test_nodeInVolPrior_gap_year_is_zero(self, spark):
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2022, 2022, "a2", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: r["nodeInVolPrior"] for r in _with_node_priors(df).collect()}
        assert out["a1"] is None
        assert out["a2"] == 0

    def test_nodeInVolPrior_keys_on_receiving_provider(self, spark):
        # The in-volume lag is keyed on toORGNPINM, independently of the out-volume lag: in 2020
        # A sends 2 (to B and C) and B receives 1, so A's 2021 row sees nodeOutVolPrior=2 while
        # the transfer arriving at B in 2021 sees nodeInVolPrior=1.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        out = {r["fromCLAIMNO"]: (r["nodeOutVolPrior"], r["nodeInVolPrior"])
               for r in _with_node_priors(df).collect()}
        assert out["a3"] == (2, 1)


# ============================================================
# Tests for add_dyadVi — same-system flag for the two providers.
# ============================================================

def _dyad_vi_schema():
    return StructType([
        StructField("fromproviderSysId", IntegerType(), True),
        StructField("toproviderSysId", IntegerType(), True),
    ])


def make_dyad_vi_df(spark, rows):
    """rows: list of (fromproviderSysId, toproviderSysId) tuples."""
    data = [{"fromproviderSysId": f, "toproviderSysId": t} for f, t in rows]
    return spark.createDataFrame(data, schema=_dyad_vi_schema())


class TestAddDyadVi:

    def test_same_sysid_returns_1(self, spark):
        from cms.transfers import add_dyadVi
        df = make_dyad_vi_df(spark, [(7, 7)])
        assert add_dyadVi(df).collect()[0]["dyadVi"] == 1

    def test_different_sysid_returns_0(self, spark):
        from cms.transfers import add_dyadVi
        df = make_dyad_vi_df(spark, [(7, 8)])
        assert add_dyadVi(df).collect()[0]["dyadVi"] == 0

    def test_null_either_side_returns_0(self, spark):
        # Per the function, only non-null + equal -> 1, everything else -> 0.
        from cms.transfers import add_dyadVi
        df = make_dyad_vi_df(spark, [(None, 7), (7, None), (None, None)])
        results = [r["dyadVi"] for r in add_dyadVi(df).collect()]
        assert results == [0, 0, 0]


# ============================================================
# Tests for add_dyad_evt_info and add_dyad_tpa_info.
# These compute sum/mean/max over a dyad partition, so we need
# rows with the dyad column already added.
# ============================================================

def _dyad_evt_schema():
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("toevt", IntegerType(), True),
    ])


def _dyad_tpa_schema():
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("transfertpa", IntegerType(), True),
    ])


class TestAddDyadEvtInfo:

    def test_aggregates_over_dyad(self, spark):
        # A->B 2020 with toevt values [1, 0, 1] => Vol=2, Mean=2/3, includes=1
        from cms.transfers import add_dyad, add_dyad_evt_info
        rows = [
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 0},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 1},
        ]
        df = spark.createDataFrame(rows, schema=_dyad_evt_schema())
        df = add_dyad(df)
        df = add_dyad_evt_info(df)
        result = df.collect()
        for r in result:
            assert r["dyadEvtVol"] == 2
            assert r["dyadEvtMean"] == pytest.approx(2.0 / 3.0)
            assert r["dyadIncludesEvt"] == 1

    def test_no_evt_returns_zero(self, spark):
        from cms.transfers import add_dyad, add_dyad_evt_info
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 0}]
        df = spark.createDataFrame(rows, schema=_dyad_evt_schema())
        df = add_dyad(df)
        df = add_dyad_evt_info(df)
        r = df.collect()[0]
        assert r["dyadEvtVol"] == 0
        assert r["dyadEvtMean"] == pytest.approx(0.0)
        assert r["dyadIncludesEvt"] == 0

    def test_partition_by_dyad_includes_year(self, spark):
        # Two years -> two dyad partitions.
        from cms.transfers import add_dyad, add_dyad_evt_info
        rows = [
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toevt": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2021, "toevt": 0},
        ]
        df = spark.createDataFrame(rows, schema=_dyad_evt_schema())
        df = add_dyad(df)
        df = add_dyad_evt_info(df)
        by_year = {r["fromTHRU_DT_YEAR"]: r["dyadEvtVol"] for r in df.collect()}
        assert by_year[2020] == 2
        assert by_year[2021] == 0


class TestAddDyadTpaInfo:

    def test_aggregates_over_dyad(self, spark):
        from cms.transfers import add_dyad, add_dyad_tpa_info
        rows = [
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "transfertpa": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "transfertpa": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "transfertpa": 0},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "transfertpa": 0},
        ]
        df = spark.createDataFrame(rows, schema=_dyad_tpa_schema())
        df = add_dyad(df)
        df = add_dyad_tpa_info(df)
        for r in df.collect():
            assert r["dyadTpaVol"] == 2
            assert r["dyadTpaMean"] == pytest.approx(0.5)
            assert r["dyadIncludesTpa"] == 1


class TestAddDyadStrokeTreatmentInfo:
    """Composition: add_dyad_tpa_info + add_dyad_evt_info."""

    def test_adds_all_six_columns(self, spark):
        from cms.transfers import add_dyad, add_dyad_stroke_treatment_info
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toevt", IntegerType(), True),
            StructField("transfertpa", IntegerType(), True),
        ])
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020,
                 "toevt": 1, "transfertpa": 0}]
        df = spark.createDataFrame(rows, schema=schema)
        df = add_dyad(df)
        df = add_dyad_stroke_treatment_info(df)
        for c in ("dyadEvtVol", "dyadEvtMean", "dyadIncludesEvt",
                  "dyadTpaVol", "dyadTpaMean", "dyadIncludesTpa"):
            assert c in df.columns


# ============================================================
# Tests for add_dyadAcrossCounties / add_dyadAcrossStates.
# ============================================================

def _across_counties_schema():
    return StructType([
        StructField("fromproviderFIPS", StringType(), True),
        StructField("toproviderFIPS", StringType(), True),
    ])


def _across_states_schema():
    return StructType([
        StructField("fromproviderStateFIPS", StringType(), True),
        StructField("toproviderStateFIPS", StringType(), True),
    ])


class TestAddDyadAcrossCounties:

    def test_different_counties_returns_1(self, spark):
        from cms.transfers import add_dyadAcrossCounties
        rows = [{"fromproviderFIPS": "01001", "toproviderFIPS": "01003"}]
        df = spark.createDataFrame(rows, schema=_across_counties_schema())
        assert add_dyadAcrossCounties(df).collect()[0]["dyadAcrossCounties"] == 1

    def test_same_county_returns_0(self, spark):
        from cms.transfers import add_dyadAcrossCounties
        rows = [{"fromproviderFIPS": "01001", "toproviderFIPS": "01001"}]
        df = spark.createDataFrame(rows, schema=_across_counties_schema())
        assert add_dyadAcrossCounties(df).collect()[0]["dyadAcrossCounties"] == 0

    def test_null_either_side_returns_null(self, spark):
        from cms.transfers import add_dyadAcrossCounties
        rows = [
            {"fromproviderFIPS": None, "toproviderFIPS": "01001"},
            {"fromproviderFIPS": "01001", "toproviderFIPS": None},
            {"fromproviderFIPS": None, "toproviderFIPS": None},
        ]
        df = spark.createDataFrame(rows, schema=_across_counties_schema())
        results = [r["dyadAcrossCounties"] for r in add_dyadAcrossCounties(df).collect()]
        assert results == [None, None, None]


class TestAddDyadAcrossStates:

    def test_different_states_returns_1(self, spark):
        from cms.transfers import add_dyadAcrossStates
        rows = [{"fromproviderStateFIPS": "01", "toproviderStateFIPS": "02"}]
        df = spark.createDataFrame(rows, schema=_across_states_schema())
        assert add_dyadAcrossStates(df).collect()[0]["dyadAcrossStates"] == 1

    def test_same_state_returns_0(self, spark):
        from cms.transfers import add_dyadAcrossStates
        rows = [{"fromproviderStateFIPS": "01", "toproviderStateFIPS": "01"}]
        df = spark.createDataFrame(rows, schema=_across_states_schema())
        assert add_dyadAcrossStates(df).collect()[0]["dyadAcrossStates"] == 0

    def test_null_either_side_returns_null(self, spark):
        from cms.transfers import add_dyadAcrossStates
        rows = [
            {"fromproviderStateFIPS": None, "toproviderStateFIPS": "01"},
            {"fromproviderStateFIPS": "01", "toproviderStateFIPS": None},
            {"fromproviderStateFIPS": None, "toproviderStateFIPS": None},
        ]
        df = spark.createDataFrame(rows, schema=_across_states_schema())
        results = [r["dyadAcrossStates"] for r in add_dyadAcrossStates(df).collect()]
        assert results == [None, None, None]


# ============================================================
# Tests for add_node_stroke_treatment_info — window aggregations
# over (fromORGNPINM, fromTHRU_DT_YEAR) and (toORGNPINM, fromTHRU_DT_YEAR).
# ============================================================

def _node_stroke_schema():
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("toTHRU_DT_YEAR", IntegerType(), True),
        StructField("toevt", IntegerType(), True),
        StructField("transfertpa", IntegerType(), True),
        # add_node_stroke_treatment_info calls add_node_evtOrTpa_info, which reads this flag
        # (built upstream by add_transferEvtOrTpa: 1 iff toevt==1 or transfertpa==1), and
        # add_node_treatment_group_info, which reads the four flags _add_treatment_groups adds.
        StructField("transferEvtOrTpa", IntegerType(), True),
    ])


def _add_treatment_groups(df):
    from cms.transfers import (add_transferTpaOnly, add_transferEvtOnly,
                               add_transferEvtAndTpa, add_transferNoEvtNorTpa)
    for f in (add_transferTpaOnly, add_transferEvtOnly, add_transferEvtAndTpa, add_transferNoEvtNorTpa):
        df = f(df)
    return df


_NODE_TREATMENT_GROUP_COLUMNS = tuple(f"node{side}{group}{stat}"
                                      for side in ("From", "To")
                                      for group in ("TpaOnly", "EvtOnly", "EvtAndTpa", "NoEvtNorTpa")
                                      for stat in ("Vol", "Mean"))


class TestAddNodeStrokeTreatmentInfo:

    def test_adds_columns(self, spark):
        from cms.transfers import add_node_stroke_treatment_info
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200,
                 "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
                 "toevt": 1, "transfertpa": 0, "transferEvtOrTpa": 1}]
        df = _add_treatment_groups(spark.createDataFrame(rows, schema=_node_stroke_schema()))
        result = add_node_stroke_treatment_info(df)
        for c in ("nodeFromEvtVol", "nodeFromTpaVol", "nodeFromEvtMean", "nodeFromTpaMean",
                  "nodeToEvtVol", "nodeToTpaVol", "nodeToEvtMean", "nodeToTpaMean",
                  "nodeFromEvtOrTpaVol", "nodeFromEvtOrTpaMean",
                  "nodeToEvtOrTpaVol", "nodeToEvtOrTpaMean") + _NODE_TREATMENT_GROUP_COLUMNS:
            assert c in result.columns

    def test_aggregations_per_provider(self, spark):
        # From-provider 100 in 2020 sends 3 transfers: toevt = [1, 0, 1], transfertpa = [1, 1, 0],
        # so transferEvtOrTpa = [1, 1, 1] (every transfer got evt or tpa).
        from cms.transfers import add_node_stroke_treatment_info
        rows = [
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020, "toevt": 1, "transfertpa": 1, "transferEvtOrTpa": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020, "toevt": 0, "transfertpa": 1, "transferEvtOrTpa": 1},
            {"fromORGNPINM": 100, "toORGNPINM": 300, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020, "toevt": 1, "transfertpa": 0, "transferEvtOrTpa": 1},
        ]
        df = _add_treatment_groups(spark.createDataFrame(rows, schema=_node_stroke_schema()))
        result = add_node_stroke_treatment_info(df).collect()
        for r in result:
            assert r["nodeFromEvtVol"] == 2
            assert r["nodeFromTpaVol"] == 2
            assert r["nodeFromEvtMean"] == pytest.approx(2.0 / 3.0)
            assert r["nodeFromTpaMean"] == pytest.approx(2.0 / 3.0)
            assert r["nodeFromEvtOrTpaVol"] == 3
            assert r["nodeFromEvtOrTpaMean"] == pytest.approx(1.0)


# ============================================================
# Tests for add_node_evtOrTpa_info.
# ============================================================

def _node_evtortpa_schema():
    return StructType([
        StructField("fromORGNPINM",     IntegerType(), True),
        StructField("toORGNPINM",       IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("transferEvtOrTpa", IntegerType(), True),
    ])


def make_node_evtortpa_df(spark, rows):
    """rows: list of (fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, transferEvtOrTpa)."""
    cols = ["fromORGNPINM", "toORGNPINM", "fromTHRU_DT_YEAR", "transferEvtOrTpa"]
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=_node_evtortpa_schema())


class TestAddNodeEvtOrTpaInfo:

    def test_adds_four_columns(self, spark):
        from cms.transfers import add_node_evtOrTpa_info
        out = add_node_evtOrTpa_info(make_node_evtortpa_df(spark, [(100, 200, 2020, 1)]))
        for c in ("nodeFromEvtOrTpaVol", "nodeFromEvtOrTpaMean",
                  "nodeToEvtOrTpaVol", "nodeToEvtOrTpaMean"):
            assert c in out.columns

    def test_from_side_aggregation(self, spark):
        # From-provider 100 in 2020: transferEvtOrTpa = [1, 0, 1] -> vol 2, mean 2/3.
        from cms.transfers import add_node_evtOrTpa_info
        df = make_node_evtortpa_df(spark, [
            (100, 200, 2020, 1),
            (100, 200, 2020, 0),
            (100, 300, 2020, 1),
        ])
        for r in add_node_evtOrTpa_info(df).collect():
            assert r["nodeFromEvtOrTpaVol"] == 2
            assert r["nodeFromEvtOrTpaMean"] == pytest.approx(2.0 / 3.0)

    def test_to_side_aggregation(self, spark):
        # Receiver 200 gets 2 transfers in 2020 (evtOrTpa 1, 0) -> vol 1, mean 0.5;
        # receiver 300 gets 1 (evtOrTpa 1) -> vol 1, mean 1.0. Distinct senders so the
        # to-side window is exercised independently of the from-side window.
        from cms.transfers import add_node_evtOrTpa_info
        df = make_node_evtortpa_df(spark, [
            (100, 200, 2020, 1),
            (101, 200, 2020, 0),
            (100, 300, 2020, 1),
        ])
        by = {r["toORGNPINM"]: (r["nodeToEvtOrTpaVol"], r["nodeToEvtOrTpaMean"])
              for r in add_node_evtOrTpa_info(df).collect()}
        assert by[200] == (1, pytest.approx(0.5))
        assert by[300] == (1, pytest.approx(1.0))


# ============================================================
# Tests for add_node_treatment_group_info.
# ============================================================

def make_node_treatment_df(spark, rows):
    """rows: list of (fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, toevt, transfertpa); adds the four group flags."""
    cols = ["fromORGNPINM", "toORGNPINM", "fromTHRU_DT_YEAR", "toevt", "transfertpa"]
    schema = StructType([StructField(c, IntegerType(), True) for c in cols])
    return _add_treatment_groups(spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=schema))


class TestAddNodeTreatmentGroupInfo:

    def test_adds_sixteen_columns(self, spark):
        from cms.transfers import add_node_treatment_group_info
        out = add_node_treatment_group_info(make_node_treatment_df(spark, [(100, 200, 2020, 1, 1)]))
        for c in _NODE_TREATMENT_GROUP_COLUMNS:
            assert c in out.columns

    def test_from_side_aggregation(self, spark):
        # Sender 100 in 2020, 5 transfers (toevt, transfertpa): tpa only x1, evt only x1, both x1, neither x2.
        # Sender 101 is another provider and sender 100 in 2021 another year: neither is counted.
        from cms.transfers import add_node_treatment_group_info
        df = make_node_treatment_df(spark, [
            (100, 200, 2020, 0, 1),
            (100, 200, 2020, 1, 0),
            (100, 300, 2020, 1, 1),
            (100, 300, 2020, 0, 0),
            (100, 300, 2020, None, 0),
            (101, 200, 2020, 1, 1),
            (100, 200, 2021, 1, 1),
        ])
        rows = [r for r in add_node_treatment_group_info(df).collect()
                if r["fromORGNPINM"] == 100 and r["fromTHRU_DT_YEAR"] == 2020]
        assert len(rows) == 5
        for r in rows:
            assert (r["nodeFromTpaOnlyVol"], r["nodeFromEvtOnlyVol"],
                    r["nodeFromEvtAndTpaVol"], r["nodeFromNoEvtNorTpaVol"]) == (1, 1, 1, 2)
            assert r["nodeFromTpaOnlyMean"] == pytest.approx(0.2)
            assert r["nodeFromEvtOnlyMean"] == pytest.approx(0.2)
            assert r["nodeFromEvtAndTpaMean"] == pytest.approx(0.2)
            assert r["nodeFromNoEvtNorTpaMean"] == pytest.approx(0.4)

    def test_to_side_aggregation(self, spark):
        # Receiver 200 in 2020 gets tpa only and both from distinct senders -> 0.5, 0.5;
        # receiver 300 gets one neither -> 1.0. Each receiver's four Means sum to 1.
        from cms.transfers import add_node_treatment_group_info
        df = make_node_treatment_df(spark, [
            (100, 200, 2020, 0, 1),
            (101, 200, 2020, 1, 1),
            (100, 300, 2020, 0, 0),
        ])
        by = {r["toORGNPINM"]: r for r in add_node_treatment_group_info(df).collect()}
        assert by[200]["nodeToTpaOnlyMean"] == pytest.approx(0.5)
        assert by[200]["nodeToEvtAndTpaMean"] == pytest.approx(0.5)
        assert by[200]["nodeToEvtAndTpaVol"] == 1
        assert by[300]["nodeToNoEvtNorTpaMean"] == pytest.approx(1.0)
        for r in by.values():
            assert sum(r[f"nodeTo{g}Mean"] for g in ("TpaOnly", "EvtOnly", "EvtAndTpa", "NoEvtNorTpa")) == pytest.approx(1.0)


# ============================================================
# Tests for add_node_revenue_info.
# ============================================================

def _node_revenue_schema():
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("toTHRU_DT_YEAR", IntegerType(), True),
        StructField("fromed", IntegerType(), True),
        StructField("fromct", IntegerType(), True),
        StructField("frommri", IntegerType(), True),
        StructField("toed", IntegerType(), True),
        StructField("toct", IntegerType(), True),
        StructField("tomri", IntegerType(), True),
    ])


class TestAddNodeRevenueInfo:

    def test_adds_twelve_columns(self, spark):
        from cms.transfers import add_node_revenue_info
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200,
                 "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
                 "fromed": 1, "fromct": 0, "frommri": 0,
                 "toed": 1, "toct": 1, "tomri": 1}]
        df = spark.createDataFrame(rows, schema=_node_revenue_schema())
        result = add_node_revenue_info(df)
        for c in ("nodeFromEdVol", "nodeFromEdMean", "nodeFromCtVol", "nodeFromCtMean",
                  "nodeFromMriVol", "nodeFromMriMean",
                  "nodeToEdVol", "nodeToEdMean", "nodeToCtVol", "nodeToCtMean",
                  "nodeToMriVol", "nodeToMriMean"):
            assert c in result.columns

    def test_aggregations_per_provider(self, spark):
        # From-provider 100 in 2020 has 3 transfers; fromed = [1, 0, 1], frommri = [1, 1, 1]
        from cms.transfers import add_node_revenue_info
        rows = [
            {"fromORGNPINM": 100, "toORGNPINM": 200, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
             "fromed": 1, "fromct": 1, "frommri": 1, "toed": 0, "toct": 0, "tomri": 0},
            {"fromORGNPINM": 100, "toORGNPINM": 300, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
             "fromed": 0, "fromct": 0, "frommri": 1, "toed": 0, "toct": 0, "tomri": 0},
            {"fromORGNPINM": 100, "toORGNPINM": 400, "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
             "fromed": 1, "fromct": 0, "frommri": 1, "toed": 0, "toct": 0, "tomri": 0},
        ]
        df = spark.createDataFrame(rows, schema=_node_revenue_schema())
        result = add_node_revenue_info(df).collect()
        for r in result:
            assert r["nodeFromEdVol"] == 2
            assert r["nodeFromCtVol"] == 1
            assert r["nodeFromMriVol"] == 3
            assert r["nodeFromEdMean"] == pytest.approx(2.0 / 3.0)
            assert r["nodeFromMriMean"] == pytest.approx(1.0)


# ============================================================
# Tests for add_node_from_to_info — set and size of partners
# per node and year.
# ============================================================

class TestAddNodeFromToInfo:

    def test_adds_four_columns(self, spark):
        from cms.transfers import add_node_from_to_info
        rows = [(100, 200, 2020, 2020, "a1", "b1")]
        df = make_raw_transfers_df(spark, rows)
        result = add_node_from_to_info(df)
        for c in ("nodeFromSetOfToNodes", "nodeFromSizeOfToNodes",
                  "nodeToSetOfFromNodes", "nodeToSizeOfFromNodes"):
            assert c in result.columns

    def test_set_collects_partners(self, spark):
        # From-provider 100 in 2020 sends to {200, 300, 400}
        # To-provider 200 in 2020 receives from {100, 500}
        from cms.transfers import add_node_from_to_info
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 400, 2020, 2020, "a3", "d1"),
            (500, 200, 2020, 2020, "e1", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        result = add_node_from_to_info(df).collect()
        by_claim = {r["fromCLAIMNO"]: r for r in result}
        assert set(by_claim["a1"]["nodeFromSetOfToNodes"]) == {200, 300, 400}
        assert by_claim["a1"]["nodeFromSizeOfToNodes"] == 3
        assert set(by_claim["a1"]["nodeToSetOfFromNodes"]) == {100, 500}
        assert by_claim["a1"]["nodeToSizeOfFromNodes"] == 2

    def test_year_partitions_independent(self, spark):
        from cms.transfers import add_node_from_to_info
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
        ]
        df = make_raw_transfers_df(spark, rows)
        result = add_node_from_to_info(df).collect()
        by_claim = {r["fromCLAIMNO"]: r for r in result}
        assert by_claim["a1"]["nodeFromSizeOfToNodes"] == 2
        assert by_claim["a2"]["nodeFromSizeOfToNodes"] == 2
        assert by_claim["a3"]["nodeFromSizeOfToNodes"] == 1


# ============================================================
# Tests for nodeHhiPrior (add_nodeHhi, then add_node_prior_info).
# ============================================================

class TestNodeHhiPrior:

    def test_columns_added(self, spark):
        rows = [(100, 200, 2020, 2020, "a1", "b1")]
        df = _run_hhi_info_pipeline(spark, rows)
        assert "nodeHhi" in df.columns
        assert "nodeHhiPrior" in df.columns

    def test_prior_year_value_propagated(self, spark):
        # A has HHI=1.0 in both 2020 and 2021 -> nodeHhiPrior for 2021 is 1.0
        # and for 2020 is None (no prior).
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2021, 2021, "a2", "b2"),
        ]
        df = _run_hhi_info_pipeline(spark, rows)
        out = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"] for r in df.collect()}
        assert out[2020] is None
        assert out[2021] == pytest.approx(1.0)

    def test_prior_carries_distinct_value_not_current(self, spark):
        # 2020: A -> B, A -> C (one each) -> HHI = 0.5
        # 2021: all of A's transfers go to B          -> HHI = 1.0
        # The prior for 2021 must be 0.5 (the 2020 value), NOT 1.0 (the current
        # year). The all-1.0 fixture in test_prior_year_value_propagated cannot
        # distinguish these two; this one can.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
            (100, 200, 2021, 2021, "a4", "b3"),
        ]
        df = _run_hhi_info_pipeline(spark, rows)
        out = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"] for r in df.collect()}
        assert out[2020] is None
        assert out[2021] == pytest.approx(0.5)

    def test_year_gap_yields_null_prior(self, spark):
        # A is present in 2020 and 2022 only (no 2021). add_column_prior keeps the
        # lagged value only when the year delta is exactly 1, so 2022's prior must
        # be None -- NOT 2020's HHI -- because the gap is 2 years.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),  # 2020 HHI = 0.5
            (100, 200, 2022, 2022, "a3", "b2"),  # 2022 HHI = 1.0, prior must be None
        ]
        df = _run_hhi_info_pipeline(spark, rows)
        out = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"] for r in df.collect()}
        assert out[2020] is None
        assert out[2022] is None

    def test_prior_is_isolated_per_node(self, spark):
        # Two sending nodes with different trajectories share one DataFrame.
        # Each node's prior must come from its own history, not the other node's.
        #   A: 2020 HHI=0.5 (B,C), 2021 HHI=1.0 (all B)   -> prior[2021]=0.5
        #   D: 2020 HHI=1.0 (all E), 2021 HHI=0.5 (E,F)   -> prior[2021]=1.0
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            (100, 200, 2021, 2021, "a3", "b2"),
            (100, 200, 2021, 2021, "a4", "b3"),
            (400, 500, 2020, 2020, "d1", "e1"),
            (400, 500, 2020, 2020, "d2", "e2"),
            (400, 500, 2021, 2021, "d3", "e3"),
            (400, 600, 2021, 2021, "d4", "f1"),
        ]
        df = _run_hhi_info_pipeline(spark, rows)
        rows_out = df.collect()
        a_prior = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"]
                   for r in rows_out if r["fromORGNPINM"] == 100}
        d_prior = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"]
                   for r in rows_out if r["fromORGNPINM"] == 400}
        assert a_prior[2021] == pytest.approx(0.5)
        assert d_prior[2021] == pytest.approx(1.0)

    def test_prior_broadcast_uniform_across_rows_in_node_year(self, spark):
        # When a node-year has several transfer rows, add_column_prior broadcasts
        # the prior value to every row via max() over (who, when). Assert all 2021
        # rows for A carry the same nodeHhiPrior.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),  # 2020 HHI = 0.5
            (100, 200, 2021, 2021, "a3", "b2"),
            (100, 200, 2021, 2021, "a4", "b3"),
            (100, 300, 2021, 2021, "a5", "c2"),  # multiple 2021 rows
        ]
        df = _run_hhi_info_pipeline(spark, rows)
        priors_2021 = {r["nodeHhiPrior"]
                       for r in df.collect() if r["fromTHRU_DT_YEAR"] == 2021}
        assert len(priors_2021) == 1
        assert next(iter(priors_2021)) == pytest.approx(0.5)


# ============================================================
# Invariant / property tests for the HHI math. These do not check a
# single hard-coded value but the mathematical properties that make
# nodeHhi a genuine Herfindahl-Hirschman index.
# ============================================================

def _distinct_props_for(df, from_npi, year):
    """Return the set of distinct dyadProportionTransfersOut values for a
    (from_npi, year). Each destination dyad has one proportion, repeated on
    every transfer row of that dyad, so dedup recovers the per-destination shares."""
    rows = df.filter((df.fromORGNPINM == from_npi)
                     & (df.fromTHRU_DT_YEAR == year)).collect()
    # key by toORGNPINM to get one share per destination
    by_dest = {}
    for r in rows:
        by_dest[r["toORGNPINM"]] = r["dyadProportionTransfersOut"]
    return by_dest


class TestNodeHhiInvariants:

    def test_proportions_sum_to_one(self, spark):
        # The shares of transfers across destinations must sum to 1.0 for each
        # sending node-year -- this is what guarantees nodeHhi is a true HHI and
        # validates nodeOutVol as the correct denominator.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 300, 2020, 2020, "a4", "c1"),
            (100, 400, 2020, 2020, "a5", "d1"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        shares = _distinct_props_for(df, 100, 2020)
        assert sum(shares.values()) == pytest.approx(1.0)

    @pytest.mark.parametrize("rows,n_dest", [
        # single destination
        ([(100, 200, 2020, 2020, "a1", "b1")], 1),
        # two even
        ([(100, 200, 2020, 2020, "a1", "b1"),
          (100, 300, 2020, 2020, "a2", "c1")], 2),
        # three skewed
        ([(100, 200, 2020, 2020, "a1", "b1"),
          (100, 200, 2020, 2020, "a2", "b2"),
          (100, 300, 2020, 2020, "a3", "c1"),
          (100, 400, 2020, 2020, "a4", "d1")], 3),
        # four even
        ([(100, 200, 2020, 2020, "a1", "b1"),
          (100, 300, 2020, 2020, "a2", "c1"),
          (100, 400, 2020, 2020, "a3", "d1"),
          (100, 500, 2020, 2020, "a4", "e1")], 4),
    ])
    def test_hhi_within_one_over_n_and_one(self, spark, rows, n_dest):
        # For any distribution over N distinct destinations: 1/N <= HHI <= 1.
        df = _run_hhi_pipeline(spark, rows)
        hhi = _hhi_for(df, 100, 2020)
        assert (1.0 / n_dest) - 1e-9 <= hhi <= 1.0 + 1e-9

    def test_more_concentrated_has_higher_hhi(self, spark):
        # Same number of destinations (2) for both nodes, but A is evenly split
        # (HHI=0.5) and D is skewed 3:1 (HHI=0.625). More concentration -> higher HHI.
        rows = [
            # node A: 1 + 1 (even)
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 300, 2020, 2020, "a2", "c1"),
            # node D: 3 + 1 (skewed)
            (400, 200, 2020, 2020, "d1", "b2"),
            (400, 200, 2020, 2020, "d2", "b3"),
            (400, 200, 2020, 2020, "d3", "b4"),
            (400, 300, 2020, 2020, "d4", "c2"),
        ]
        df = _run_hhi_pipeline(spark, rows)
        even = _hhi_for(df, 100, 2020)
        skewed = _hhi_for(df, 400, 2020)
        assert even == pytest.approx(0.5)
        assert skewed == pytest.approx(0.625)
        assert skewed > even


# ============================================================
# Numerical robustness and determinism of the HHI computation.
# ============================================================

class TestNodeHhiNumerical:

    def test_repeating_fraction_seven_destinations(self, spark):
        # 7 destinations, one transfer each -> each share = 1/7 (a non-terminating
        # binary fraction). HHI = 7 * (1/7)^2 = 1/7. Confirms no exact-equality
        # fragility around repeating fractions.
        rows = [(100, 200 + i, 2020, 2020, f"a{i}", f"b{i}") for i in range(7)]
        df = _run_hhi_pipeline(spark, rows)
        assert _hhi_for(df, 100, 2020) == pytest.approx(1.0 / 7.0)

    def test_large_n_concentration_matches_closed_form(self, spark):
        # 50 transfers to B and 1 to C -> nodeOutVol = 51.
        # shares 50/51 and 1/51 -> HHI = (50/51)^2 + (1/51)^2, and <= 1.0.
        rows = ([(100, 200, 2020, 2020, f"a{i}", f"b{i}") for i in range(50)]
                + [(100, 300, 2020, 2020, "a50", "c1")])
        df = _run_hhi_pipeline(spark, rows)
        expected = (50.0 / 51.0) ** 2 + (1.0 / 51.0) ** 2
        hhi = _hhi_for(df, 100, 2020)
        assert hhi == pytest.approx(expected)
        assert hhi <= 1.0

    def test_dedup_is_order_independent(self, spark):
        # 4 transfers A->B + 1 A->C in 2020. The dyad-dedup window tie-breaks
        # arbitrarily among identical-year rows; because all rows in a dyad carry
        # the same proportion, HHI must be identical regardless of input row order.
        rows = [
            (100, 200, 2020, 2020, "a1", "b1"),
            (100, 200, 2020, 2020, "a2", "b2"),
            (100, 200, 2020, 2020, "a3", "b3"),
            (100, 200, 2020, 2020, "a4", "b4"),
            (100, 300, 2020, 2020, "a5", "c1"),
        ]
        hhi_forward = _hhi_for(_run_hhi_pipeline(spark, rows), 100, 2020)
        hhi_reversed = _hhi_for(_run_hhi_pipeline(spark, list(reversed(rows))), 100, 2020)
        # 4/5 and 1/5 -> 0.64 + 0.04 = 0.68
        assert hhi_forward == pytest.approx(0.68)
        assert hhi_reversed == pytest.approx(hhi_forward)


# ============================================================
# Tests for composition wrappers: add_dyad_info, add_node_info,
# add_node_and_dyad_info. These chain many primitives; verify the
# expected columns are present after the chain.
# ============================================================

class TestAddDyadInfo:

    def test_adds_expected_columns(self, spark):
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromproviderSysId", IntegerType(), True),
            StructField("toproviderSysId", IntegerType(), True),
            StructField("fromproviderFIPS", StringType(), True),
            StructField("toproviderFIPS", StringType(), True),
            StructField("fromproviderStateFIPS", StringType(), True),
            StructField("toproviderStateFIPS", StringType(), True),
        ])
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200,
                 "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
                 "fromCLAIMNO": "a1", "toCLAIMNO": "b1",
                 "fromproviderSysId": 7, "toproviderSysId": 7,
                 "fromproviderFIPS": "01001", "toproviderFIPS": "01001",
                 "fromproviderStateFIPS": "01", "toproviderStateFIPS": "01"}]
        df = spark.createDataFrame(rows, schema=schema)
        df = _with_dyad_priors(df)
        for c in ("dyad", "dyadVi", "dyadTransferVol",
                  "dyadProportionTransfersOut", "dyadProportionTransfersIn",
                  "dyadAcrossCounties", "dyadAcrossStates", "dyadTransferVolPrior",
                  "dyadProportionTransfersOutPrior", "dyadProportionTransfersInPrior"):
            assert c in df.columns

    def test_dyad_prior_is_keyed_on_the_dyad_pair_not_the_sender(self, spark):
        # Sender 100 sends to two receivers (200, 300) in both 2020 and 2021, with the
        # mix flipping between years. The prior-year column must carry each *dyad's* own
        # value a year earlier -- keying on the sender alone (the old bug) would broadcast
        # one arbitrary partner's value to both dyads and fail this test.
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromproviderSysId", IntegerType(), True),
            StructField("toproviderSysId", IntegerType(), True),
            StructField("fromproviderFIPS", StringType(), True),
            StructField("toproviderFIPS", StringType(), True),
            StructField("fromproviderStateFIPS", StringType(), True),
            StructField("toproviderStateFIPS", StringType(), True),
        ])
        # (year, to, n_claims): 2020 -> 200 gets 3/4, 300 gets 1/4; 2021 flips.
        spec = [(2020, 200, 3), (2020, 300, 1), (2021, 200, 1), (2021, 300, 3)]
        rows, k = [], 0
        for year, to, n in spec:
            for _ in range(n):
                k += 1
                rows.append({"fromORGNPINM": 100, "toORGNPINM": to,
                             "fromTHRU_DT_YEAR": year, "toTHRU_DT_YEAR": year,
                             "fromCLAIMNO": f"f{k}", "toCLAIMNO": f"t{k}",
                             "fromproviderSysId": 7, "toproviderSysId": 7,
                             "fromproviderFIPS": "01001", "toproviderFIPS": "01001",
                             "fromproviderStateFIPS": "01", "toproviderStateFIPS": "01"})
        df = spark.createDataFrame(rows, schema=schema)
        df = _with_dyad_priors(df)
        out = {(r["toORGNPINM"], r["fromTHRU_DT_YEAR"]):
               (r["dyadProportionTransfersOut"], r["dyadProportionTransfersOutPrior"])
               for r in df.collect()}
        # current-year proportions
        assert out[(200, 2020)][0] == 0.75 and out[(300, 2020)][0] == 0.25
        assert out[(200, 2021)][0] == 0.25 and out[(300, 2021)][0] == 0.75
        # 2020 is each dyad's first year -> no prior
        assert out[(200, 2020)][1] is None and out[(300, 2020)][1] is None
        # 2021 prior must equal the *same* dyad's 2020 value, not the partner's
        assert out[(200, 2021)][1] == 0.75
        assert out[(300, 2021)][1] == 0.25
        vol = {(r["toORGNPINM"], r["fromTHRU_DT_YEAR"]): r["dyadTransferVolPrior"] for r in df.collect()}
        assert vol[(200, 2020)] is None and vol[(300, 2020)] is None
        assert vol[(200, 2021)] == 3 and vol[(300, 2021)] == 1

    def test_year_gap_prior_is_zero_not_null(self, spark):
        # add_dyad_prior_info passes gapFill=0 for the dyad proportions. A dyad row exists
        # only when the pair had >=1 transfer that year, so a >1-year gap means the
        # pair had zero transfers -- a true 0 numerator (0/nodeVol). The gap-year
        # prior must therefore be 0.0, while each dyad's first observed year stays
        # null and contiguous years still carry the real prior value.
        #   100->200: present 2020 and 2022 (GAP in 2021)
        #   100->300: present 2020 and 2021 (contiguous, sender stays active in 2021)
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromproviderSysId", IntegerType(), True),
            StructField("toproviderSysId", IntegerType(), True),
            StructField("fromproviderFIPS", StringType(), True),
            StructField("toproviderFIPS", StringType(), True),
            StructField("fromproviderStateFIPS", StringType(), True),
            StructField("toproviderStateFIPS", StringType(), True),
        ])
        # (year, to): the (100->200) dyad skips 2021; (100->300) covers 2020 and 2021.
        spec = [(2020, 200), (2020, 300), (2021, 300), (2022, 200)]
        rows = []
        for k, (year, to) in enumerate(spec):
            rows.append({"fromORGNPINM": 100, "toORGNPINM": to,
                         "fromTHRU_DT_YEAR": year, "toTHRU_DT_YEAR": year,
                         "fromCLAIMNO": f"f{k}", "toCLAIMNO": f"t{k}",
                         "fromproviderSysId": 7, "toproviderSysId": 7,
                         "fromproviderFIPS": "01001", "toproviderFIPS": "01001",
                         "fromproviderStateFIPS": "01", "toproviderStateFIPS": "01"})
        df = spark.createDataFrame(rows, schema=schema)
        df = _with_dyad_priors(df)
        out = {(r["toORGNPINM"], r["fromTHRU_DT_YEAR"]):
               (r["dyadProportionTransfersOutPrior"], r["dyadProportionTransfersInPrior"])
               for r in df.collect()}
        # (100->200): first year 2020 -> null prior; 2022 follows a 1-year gap -> gapFill 0.0
        assert out[(200, 2020)] == (None, None)
        assert out[(200, 2022)] == (0.0, 0.0)
        # (100->300): contiguous, so the real 2020 prior still flows to 2021 (not overwritten by 0)
        assert out[(300, 2020)] == (None, None)
        assert out[(300, 2021)][0] is not None and out[(300, 2021)][0] != 0.0
        vol = {(r["toORGNPINM"], r["fromTHRU_DT_YEAR"]): r["dyadTransferVolPrior"] for r in df.collect()}
        assert vol[(200, 2020)] is None and vol[(200, 2022)] == 0
        assert vol[(300, 2020)] is None and vol[(300, 2021)] == 1

    def test_new_pair_prior_is_zero_when_a_provider_was_seen_before(self, spark):
        # A pair's first year has no row in the year before. When the sending or the
        # receiving provider has a transfer in an earlier year, that year is in the data,
        # so the pair's priors are 0, not null; with both providers new they stay null.
        #   100->200 2020: everyone's first year
        #   100->300 2021: new pair, sender 100 seen in 2020
        #   400->200 2021: new pair, receiver 200 seen in 2020
        #   500->600 2021: new pair, both providers new
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromproviderSysId", IntegerType(), True),
            StructField("toproviderSysId", IntegerType(), True),
            StructField("fromproviderFIPS", StringType(), True),
            StructField("toproviderFIPS", StringType(), True),
            StructField("fromproviderStateFIPS", StringType(), True),
            StructField("toproviderStateFIPS", StringType(), True),
        ])
        spec = [(100, 200, 2020), (100, 300, 2021), (400, 200, 2021), (500, 600, 2021)]
        rows = []
        for k, (frm, to, year) in enumerate(spec):
            rows.append({"fromORGNPINM": frm, "toORGNPINM": to,
                         "fromTHRU_DT_YEAR": year, "toTHRU_DT_YEAR": year,
                         "fromCLAIMNO": f"f{k}", "toCLAIMNO": f"t{k}",
                         "fromproviderSysId": 7, "toproviderSysId": 7,
                         "fromproviderFIPS": "01001", "toproviderFIPS": "01001",
                         "fromproviderStateFIPS": "01", "toproviderStateFIPS": "01"})
        df = _with_dyad_priors(spark.createDataFrame(rows, schema=schema))
        out = {(r["fromORGNPINM"], r["toORGNPINM"]):
               (r["dyadProportionTransfersOutPrior"], r["dyadProportionTransfersInPrior"], r["dyadTransferVolPrior"])
               for r in df.collect()}
        assert out[(100, 200)] == (None, None, None)
        assert out[(100, 300)] == (0.0, 0.0, 0)
        assert out[(400, 200)] == (0.0, 0.0, 0)
        assert out[(500, 600)] == (None, None, None)


class TestAddNodeInfo:

    def test_adds_expected_columns(self, spark):
        # add_node_info = add_node_volume_info + add_node_from_to_info + add_node_revenue_info
        from cms.transfers import add_node_info
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromed", IntegerType(), True),
            StructField("fromct", IntegerType(), True),
            StructField("frommri", IntegerType(), True),
            StructField("toed", IntegerType(), True),
            StructField("toct", IntegerType(), True),
            StructField("tomri", IntegerType(), True),
        ])
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200,
                 "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
                 "fromCLAIMNO": "a1", "toCLAIMNO": "b1",
                 "fromed": 1, "fromct": 1, "frommri": 0,
                 "toed": 0, "toct": 0, "tomri": 1}]
        df = spark.createDataFrame(rows, schema=schema)
        df = add_node_info(df)
        for c in ("nodeOutVol", "nodeInVol",
                  "nodeFromSetOfToNodes", "nodeFromSizeOfToNodes",
                  "nodeToSetOfFromNodes", "nodeToSizeOfFromNodes",
                  "nodeFromEdVol", "nodeFromCtVol", "nodeFromMriVol",
                  "nodeToEdVol", "nodeToCtVol", "nodeToMriVol"):
            assert c in df.columns


class TestAddNodeAndDyadInfo:
    """End-to-end test of the top-level composition that get_transfers calls."""

    def test_adds_node_dyad_and_hhi_columns(self, spark):
        from cms.transfers import add_node_and_dyad_info
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromed", IntegerType(), True),
            StructField("fromct", IntegerType(), True),
            StructField("frommri", IntegerType(), True),
            StructField("toed", IntegerType(), True),
            StructField("toct", IntegerType(), True),
            StructField("tomri", IntegerType(), True),
            StructField("fromproviderSysId", IntegerType(), True),
            StructField("toproviderSysId", IntegerType(), True),
            StructField("fromproviderFIPS", StringType(), True),
            StructField("toproviderFIPS", StringType(), True),
            StructField("fromproviderStateFIPS", StringType(), True),
            StructField("toproviderStateFIPS", StringType(), True),
        ])
        rows = [{"fromORGNPINM": 100, "toORGNPINM": 200,
                 "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
                 "fromCLAIMNO": "a1", "toCLAIMNO": "b1",
                 "fromed": 1, "fromct": 1, "frommri": 0,
                 "toed": 0, "toct": 0, "tomri": 1,
                 "fromproviderSysId": 7, "toproviderSysId": 8,
                 "fromproviderFIPS": "01001", "toproviderFIPS": "01003",
                 "fromproviderStateFIPS": "01", "toproviderStateFIPS": "02"}]
        df = spark.createDataFrame(rows, schema=schema)
        df = add_node_and_dyad_info(df)
        for c in ("nodeOutVol", "nodeInVol",
                  "dyad", "dyadVi", "dyadTransferVol",
                  "dyadAcrossCounties", "dyadAcrossStates",
                  "nodeHhi", "nodeHhiPrior"):
            assert c in df.columns
        # Sanity: a single A->B transfer means everything out of A goes to B
        row = df.collect()[0]
        assert row["dyadVi"] == 0
        assert row["dyadAcrossCounties"] == 1
        assert row["dyadAcrossStates"] == 1
        assert row["nodeHhi"] == pytest.approx(1.0)


# ============================================================
# Test for add_stroke_info — composes transfer-level treatment
# flags with node and dyad aggregates.
# ============================================================

class TestAddStrokeInfo:

    def test_adds_all_expected_columns(self, spark):
        from cms.transfers import add_stroke_info
        schema = StructType([
            # transfer-level inputs
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("toORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("toTHRU_DT_YEAR", IntegerType(), True),
            StructField("fromCLAIMNO", StringType(), True),
            StructField("toCLAIMNO", StringType(), True),
            StructField("fromtpa", IntegerType(), True),
            StructField("totpa", IntegerType(), True),
            StructField("fromct", IntegerType(), True),
            StructField("toct", IntegerType(), True),
            StructField("frommri", IntegerType(), True),
            StructField("tomri", IntegerType(), True),
            StructField("fromnihss", IntegerType(), True),
            StructField("tonihss", IntegerType(), True),
            StructField("fromnihssGroup", IntegerType(), True),
            StructField("tonihssGroup", IntegerType(), True),
            StructField("toevt", IntegerType(), True),
            # downstream functions used inside add_stroke_info
            StructField("dyad", StringType(), True),  # placeholder, will be overwritten
        ])
        # add_stroke_info calls add_dyad_stroke_treatment_info which references the
        # dyad column. Build one explicitly via add_dyad before calling.
        from cms.transfers import add_dyad
        base_schema = StructType([f for f in schema.fields if f.name != "dyad"])
        rows = [{
            "fromORGNPINM": 100, "toORGNPINM": 200,
            "fromTHRU_DT_YEAR": 2020, "toTHRU_DT_YEAR": 2020,
            "fromCLAIMNO": "a1", "toCLAIMNO": "b1",
            "fromtpa": 1, "totpa": 0,
            "fromct": 0, "toct": 1,
            "frommri": 0, "tomri": 1,
            "fromnihss": None, "tonihss": 7,
            "fromnihssGroup": None, "tonihssGroup": 2,
            "toevt": 1,
        }]
        df = spark.createDataFrame(rows, schema=base_schema)
        df = add_dyad(df)
        df = add_stroke_info(df)
        for c in ("transfertpa", "transferct", "transfermri",
                  "transfernihss", "transfernihssGroup",
                  "nodeFromEvtVol", "nodeFromTpaVol", "nodeToEvtVol", "nodeToTpaVol",
                  "dyadEvtVol", "dyadTpaVol", "dyadIncludesEvt", "dyadIncludesTpa",
                  "transferTpaOnly", "transferEvtOnly", "transferEvtAndTpa", "transferNoEvtNorTpa",
                  "nodeFromEvtAndTpaMean", "nodeToEvtAndTpaMean"):
            assert c in df.columns
        row = df.collect()[0]
        assert row["transferEvtAndTpa"] == 1   # transfertpa=1 (fromtpa), toevt=1
        assert row["transfertpa"] == 1   # fromtpa=1
        assert row["transferct"] == 1    # toct=1
        assert row["transfermri"] == 1   # tomri=1
        assert row["transfernihss"] == 7  # fromnihss null -> takes tonihss
        assert row["transfernihssGroup"] == 2


# ============================================================
# End-to-end tests of get_transfers built from raw single-provider
# "stays" DataFrames. Each side starts as ipBase rows for ONE provider,
# is run through the upstream date pipeline (add_admission_date_info +
# add_through_date_info), and is enriched with per-stay revenue flags
# (ed/ct/mri) plus the provider-level attributes (providerSysId,
# providerFIPS, providerStateFIPS) that downstream functions read.
# ============================================================

def _make_real_claim_df(spark, claim_type, rows):
    """Build a DF using the production cms.schemas claim schema, padding
    unspecified fields with NULL. Duplicated locally to keep this file
    self-contained (mirrors the helper in test_base.py / test_stays.py)."""
    from cms.schemas import schemas
    schema = schemas[claim_type]
    field_names = [f.name for f in schema.fields]
    padded = [{name: r.get(name) for name in field_names} for r in rows]
    return spark.createDataFrame(padded, schema=schema)


def _build_single_provider_stays_df(spark, orgnpinm, sysid, fips, state_fips, stays):
    """Build a stays DataFrame for ONE provider, starting from raw ipBase rows.

    Pipeline:
        1) raw ipBase rows (DSYSRTKY, CLAIMNO, ORGNPINM, ADMSN_DT, THRU_DT)
        2) add_admission_date_info(claimType="ip")   -> ADMSN_DT_DAY, ADMSN_DT_YEAR, ADMSN_DT_MONTH
        3) add_through_date_info                      -> THRU_DT_DAY, THRU_DT_YEAR, THRU_DT_MONTH
        4) join in per-claim revenue flags (ed, ct, mri)
        5) tag every row with the provider-level attributes (sysid/fips/statefips)

    Args:
        spark: SparkSession
        orgnpinm: int provider NPI, broadcast to every stay in this DF
        sysid: providerSysId (int, broadcast)
        fips: providerFIPS (5-char county FIPS, broadcast)
        state_fips: providerStateFIPS (2-char state FIPS, broadcast)
        stays: list of dicts with keys DSYSRTKY, CLAIMNO, ADMSN_DT, THRU_DT
               and optional ed/ct/mri (default 0).
    """
    from cms.base import add_admission_date_info
    from cms.utilities import add_through_date_info

    raw = [
        {"DSYSRTKY": s["DSYSRTKY"], "CLAIMNO": s["CLAIMNO"],
         "ORGNPINM": orgnpinm,
         "ADMSN_DT": s["ADMSN_DT"], "THRU_DT": s["THRU_DT"]}
        for s in stays
    ]
    df = _make_real_claim_df(spark, "ipBase", raw)
    df = add_admission_date_info(df, claimType="ip")
    df = add_through_date_info(df)

    flags_rows = [{"DSYSRTKY": s["DSYSRTKY"], "CLAIMNO": s["CLAIMNO"],
                   "ed": s.get("ed", 0), "ct": s.get("ct", 0), "mri": s.get("mri", 0)}
                  for s in stays]
    flags_schema = StructType([
        StructField("DSYSRTKY", IntegerType(), True),
        StructField("CLAIMNO", IntegerType(), True),
        StructField("ed", IntegerType(), True),
        StructField("ct", IntegerType(), True),
        StructField("mri", IntegerType(), True),
    ])
    flags_df = spark.createDataFrame(flags_rows, schema=flags_schema)
    df = df.join(flags_df, on=["DSYSRTKY", "CLAIMNO"], how="inner")

    df = (df.withColumn("providerSysId", F.lit(sysid))
            .withColumn("providerFIPS", F.lit(fips))
            .withColumn("providerStateFIPS", F.lit(state_fips)))
    return df


def _stay(dsysrtky, claimno, admsn_dt, thru_dt, ed=0, ct=0, mri=0):
    """Compact helper to build a single stay row dict."""
    return {"DSYSRTKY": dsysrtky, "CLAIMNO": claimno,
            "ADMSN_DT": admsn_dt, "THRU_DT": thru_dt,
            "ed": ed, "ct": ct, "mri": mri}


class TestGetTransfersFromSingleProviderStays:
    """get_transfers takes two stay DataFrames (one per facility) and
    produces the transfer rows that connect them. Each test below builds
    both sides from raw ipBase rows for a single hospital and walks the
    real preprocessing pipeline before invoking get_transfers."""

    # Two providers in the same state/county (intra-system transfer)
    FROM_NPI = 100
    FROM_SYS = 7
    FROM_FIPS = "01001"
    FROM_STATE = "01"

    TO_NPI = 200
    TO_SYS = 8
    TO_FIPS = "01003"
    TO_STATE = "02"

    def _from_df(self, spark, stays, *, sysid=None, fips=None, state=None):
        return _build_single_provider_stays_df(
            spark, self.FROM_NPI,
            sysid if sysid is not None else self.FROM_SYS,
            fips if fips is not None else self.FROM_FIPS,
            state if state is not None else self.FROM_STATE,
            stays,
        )

    def _to_df(self, spark, stays, *, orgnpinm=None, sysid=None, fips=None, state=None):
        return _build_single_provider_stays_df(
            spark, orgnpinm if orgnpinm is not None else self.TO_NPI,
            sysid if sysid is not None else self.TO_SYS,
            fips if fips is not None else self.TO_FIPS,
            state if state is not None else self.TO_STATE,
            stays,
        )

    def test_single_transfer_same_day(self, spark):
        # Beneficiary 1 is discharged from A on 2020-01-15 and admitted to B
        # on the same day -> exactly one transfer row.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115, ed=1)])
        to_df = self._to_df(spark, [_stay(1, 21, 20200115, 20200120, ct=1, mri=1)])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        row = result[0]
        assert row["fromDSYSRTKY"] == 1
        assert row["fromCLAIMNO"] == 11
        assert row["toCLAIMNO"] == 21
        assert row["fromORGNPINM"] == self.FROM_NPI
        assert row["toORGNPINM"] == self.TO_NPI
        assert row["firstTransfer"] == 1

    def test_next_day_admission_counted(self, spark):
        # Discharge from A on day X, admission to B on day X+1 is allowed
        # (join uses fromTHRU_DT_DAY >= toADMSN_DT_DAY - 1).
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [_stay(1, 21, 20200116, 20200120)])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        assert result[0]["toCLAIMNO"] == 21

    def test_two_day_gap_rejected(self, spark):
        # Discharge day vs admission day differ by 2 -> not a transfer.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [_stay(1, 21, 20200117, 20200120)])
        assert get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).count() == 0

    def test_different_beneficiaries_do_not_transfer(self, spark):
        # The join requires fromDSYSRTKY == toDSYSRTKY.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [_stay(2, 21, 20200115, 20200120)])
        assert get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).count() == 0

    def test_same_provider_on_both_sides_yields_no_transfers(self, spark):
        # If both stays DFs are at the same provider, the fromORGNPINM!=toORGNPINM
        # clause drops every potential match.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(
            spark, [_stay(1, 21, 20200115, 20200120)],
            orgnpinm=self.FROM_NPI,  # both sides at provider 100
        )
        assert get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).count() == 0

    def test_multiple_candidate_to_stays_keeps_closest(self, spark):
        # Beneficiary 1 discharges from A on 2020-01-15; two candidate stays
        # at B: admission on 01-15 (closer) and on 01-16 (later). get_clean_transfers
        # should keep only the earliest toADMSN_DT_DAY.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [
            _stay(1, 21, 20200115, 20200120),  # earlier admission - kept
            _stay(1, 22, 20200116, 20200121),  # later admission   - dropped
        ])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        assert result[0]["toCLAIMNO"] == 21

    def test_multiple_candidate_from_stays_keeps_latest(self, spark):
        # Two candidate stays at A both end at/before B's admission;
        # remove_uncertain_transfers will drop the toCLAIMNO=21 row because it
        # still has two valid from-claims, leaving no transfers.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [
            _stay(1, 11, 20200110, 20200114),  # earlier discharge
            _stay(1, 12, 20200111, 20200115),  # latest discharge
        ])
        to_df = self._to_df(spark, [_stay(1, 21, 20200115, 20200120)])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        # After get_closest_from_claim, fromCLAIMNO=12 is the closest; the
        # f1->t1 row survives because each side now has a unique partner.
        assert len(result) == 1
        assert result[0]["fromCLAIMNO"] == 12

    def test_first_transfer_flag_per_beneficiary(self, spark):
        # One patient transfers twice in 2020 (mid-Jan and mid-Feb). The earlier
        # of the two transfers should be flagged firstTransfer=1.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [
            _stay(1, 11, 20200110, 20200115),
            _stay(1, 12, 20200210, 20200215),
        ])
        to_df = self._to_df(spark, [
            _stay(1, 21, 20200115, 20200120),
            _stay(1, 22, 20200215, 20200220),
        ])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        by_claim = {r["fromCLAIMNO"]: r["firstTransfer"] for r in result}
        assert by_claim == {11: 1, 12: 0}

    def test_first_transfer_after_year_keeps_priors(self, spark):
        # A 2016 transfer is no one's first transfer but feeds the 2017 dyad prior
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [
            _stay(1, 11, 20160110, 20160115),
            _stay(1, 12, 20170210, 20170215),
        ])
        to_df = self._to_df(spark, [
            _stay(1, 21, 20160115, 20160120),
            _stay(1, 22, 20170215, 20170220),
        ])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient,
                               firstTransferAfterYear=2016).collect()
        by_claim = {r["fromCLAIMNO"]: (r["firstTransfer"], r["dyadProportionTransfersOutPrior"]) for r in result}
        assert by_claim == {11: (0, None), 12: (1, pytest.approx(1.0))}

    def test_node_and_dyad_volumes_populated(self, spark):
        # Three patients each transfer once from A to B in 2020 -> nodeOutVol = 3,
        # nodeInVol = 3, dyadTransferVol = 3, dyadProportion[Out|In] = 1.0.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [
            _stay(1, 11, 20200110, 20200115),
            _stay(2, 12, 20200210, 20200215),
            _stay(3, 13, 20200310, 20200315),
        ])
        to_df = self._to_df(spark, [
            _stay(1, 21, 20200115, 20200120),
            _stay(2, 22, 20200215, 20200220),
            _stay(3, 23, 20200315, 20200320),
        ])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 3
        for r in result:
            assert r["nodeOutVol"] == 3
            assert r["nodeInVol"] == 3
            assert r["dyadTransferVol"] == 3
            assert r["dyadProportionTransfersOut"] == pytest.approx(1.0)
            assert r["dyadProportionTransfersIn"] == pytest.approx(1.0)
            # Single-destination sending hospital -> HHI = 1
            assert r["nodeHhi"] == pytest.approx(1.0)

    def test_dyad_attribute_columns_propagated(self, spark):
        # Provider attributes attached to each stays DF flow through to the
        # transfer-level dyad flags.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [_stay(1, 21, 20200115, 20200120)])
        row = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()[0]
        # Same system flag: FROM_SYS=7, TO_SYS=8 -> not same system
        assert row["dyadVi"] == 0
        # Counties differ (01001 vs 01003)
        assert row["dyadAcrossCounties"] == 1
        # States differ (01 vs 02)
        assert row["dyadAcrossStates"] == 1

    def test_intra_system_intra_county_dyad(self, spark):
        # Same sysid, same county, same state -> dyadVi=1, both across=0.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(
            spark, [_stay(1, 21, 20200115, 20200120)],
            sysid=self.FROM_SYS,  # same system as the from-side
            fips=self.FROM_FIPS,
            state=self.FROM_STATE,
        )
        row = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()[0]
        assert row["dyadVi"] == 1
        assert row["dyadAcrossCounties"] == 0
        assert row["dyadAcrossStates"] == 0

    def test_year_partitions_isolate_node_and_dyad_aggregates(self, spark):
        # A transfers to B in both 2020 and 2021. Each year should have its own
        # nodeOutVol/nodeInVol/dyadTransferVol since add_dyad encodes the year.
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [
            _stay(1, 11, 20200110, 20200115),
            _stay(2, 12, 20210110, 20210115),
            _stay(3, 13, 20210210, 20210215),
        ])
        to_df = self._to_df(spark, [
            _stay(1, 21, 20200115, 20200120),
            _stay(2, 22, 20210115, 20210120),
            _stay(3, 23, 20210215, 20210220),
        ])
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        by_year = {r["fromTHRU_DT_YEAR"]: r for r in result}
        assert by_year[2020]["nodeOutVol"] == 1
        assert by_year[2020]["dyadTransferVol"] == 1
        # In 2021 there are 2 transfers between the same pair.
        rows_2021 = [r for r in result if r["fromTHRU_DT_YEAR"] == 2021]
        assert len(rows_2021) == 2
        for r in rows_2021:
            assert r["nodeOutVol"] == 2
            assert r["dyadTransferVol"] == 2

    def test_empty_to_dataframe_yields_no_transfers(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [_stay(1, 11, 20200110, 20200115)])
        to_df = self._to_df(spark, [])
        assert get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).count() == 0

    def test_empty_from_dataframe_yields_no_transfers(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from_df(spark, [])
        to_df = self._to_df(spark, [_stay(1, 21, 20200115, 20200120)])
        assert get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).count() == 0

    def test_multi_year_multi_destination_hhi_and_prior_end_to_end(self, spark):
        # Full real-schema pipeline (raw ipBase -> get_transfers -> add_node_and_dyad_info)
        # spanning two consecutive years for one sending hospital A, with a
        # different destination mix each year:
        #   2020: A -> B (bene 1) and A -> C (bene 2)        -> 2 even dests -> HHI = 0.5
        #   2021: A -> B (benes 3 and 4)                     -> single dest  -> HHI = 1.0
        # Therefore nodeHhiPrior[2020] is None (first year) and nodeHhiPrior[2021] = 0.5.
        from cms.transfers import get_transfers
        C_NPI = 300
        from_df = self._from_df(spark, [
            _stay(1, 11, 20200110, 20200115),  # 2020 -> B
            _stay(2, 12, 20200210, 20200215),  # 2020 -> C
            _stay(3, 13, 20210110, 20210115),  # 2021 -> B
            _stay(4, 14, 20210210, 20210215),  # 2021 -> B
        ])
        to_b = self._to_df(spark, [
            _stay(1, 21, 20200115, 20200120),
            _stay(3, 23, 20210115, 20210120),
            _stay(4, 24, 20210215, 20210220),
        ])
        to_c = self._to_df(spark, [
            _stay(2, 22, 20200215, 20200220),
        ], orgnpinm=C_NPI)
        to_df = to_b.unionByName(to_c)

        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        # one transfer per beneficiary
        assert len(result) == 4

        hhi_by_year = {}
        prior_by_year = {}
        for r in result:
            assert r["fromORGNPINM"] == self.FROM_NPI
            hhi_by_year.setdefault(r["fromTHRU_DT_YEAR"], set()).add(r["nodeHhi"])
            prior_by_year.setdefault(r["fromTHRU_DT_YEAR"], set()).add(r["nodeHhiPrior"])

        # each (node, year) carries a single HHI / prior value
        assert {v for s in hhi_by_year.values() for v in s} and all(len(s) == 1 for s in hhi_by_year.values())
        assert all(len(s) == 1 for s in prior_by_year.values())

        assert next(iter(hhi_by_year[2020])) == pytest.approx(0.5)
        assert next(iter(hhi_by_year[2021])) == pytest.approx(1.0)
        assert next(iter(prior_by_year[2020])) is None
        assert next(iter(prior_by_year[2021])) == pytest.approx(0.5)


# ============================================================
# Tests for the transfers-level add_prior_hospitalization_info
# and add_comorbidity_info, which wrap the base/stays versions
# on each transfer's first inpatient admission: the to stay of
# edToInpatient, the from stay of inpatientToInpatient.
# ============================================================

_FIRST_ADMISSION_SCHEMA = StructType([StructField("transferType", IntegerType(), True)] +
                                     [StructField(side + c, IntegerType(), True)
                                      for side in ("from", "to")
                                      for c in ("DSYSRTKY", "CLAIMNO", "ADMSN_DT_DAY", "ADMSN_DT_MONTH",
                                                "THRU_DT_DAY", "THRU_DT_MONTH", "ffsFirstMonth")])


def _transfer_row(transferType, beneficiary, fromThru, **overrides):
    '''One transfer of beneficiary: the from stay admitted 9 days before fromThru (an ED visit has no admission
    date), the to stay admitted the day after fromThru and discharged 5 days later, all in month 100, FFS from
    month 1.'''
    ed = transferType == TransferType.edToInpatient
    row = {"transferType": int(transferType),
           "fromDSYSRTKY": beneficiary, "fromCLAIMNO": 10 * beneficiary + 1,
           "fromADMSN_DT_DAY": None if ed else fromThru - 9, "fromADMSN_DT_MONTH": None if ed else 100,
           "fromTHRU_DT_DAY": fromThru, "fromTHRU_DT_MONTH": 100, "fromffsFirstMonth": 1,
           "toDSYSRTKY": beneficiary, "toCLAIMNO": 10 * beneficiary + 2,
           "toADMSN_DT_DAY": fromThru + 1, "toADMSN_DT_MONTH": 100,
           "toTHRU_DT_DAY": fromThru + 6, "toTHRU_DT_MONTH": 100, "toffsFirstMonth": 1}
    return {**row, **overrides}


class TestAddPriorHospitalizationInfoTransfers:

    def _run(self, spark, rows, ip_days):
        '''ip_days: (DSYSRTKY, THRU_DT_DAY) of the inpatient claims. Returns the input and the output rows by transferType.'''
        from cms.transfers import add_prior_hospitalization_info
        transfers_df = spark.createDataFrame(rows, schema=_FIRST_ADMISSION_SCHEMA)
        ip_df = spark.createDataFrame([{"DSYSRTKY": b, "THRU_DT_DAY": d, "shortTermInpatientOrganization": 1}
                                       for b, d in ip_days],
                                      schema=StructType([StructField("DSYSRTKY", IntegerType(), True),
                                                         StructField("THRU_DT_DAY", IntegerType(), True),
                                                         StructField("shortTermInpatientOrganization", IntegerType(), True)]))
        result = add_prior_hospitalization_info(transfers_df, ip_df).collect()
        assert len(result) == len(rows)
        return transfers_df, {r["transferType"]: r for r in result}

    def test_ip_to_ip_anchors_on_from_admission(self, spark):
        # from admission at day 990: day 985 counts, day 995 is after it, day 600 is over 365 days before
        _, r = self._run(spark, [_transfer_row(TransferType.inpatientToInpatient, 1, 999)],
                         [(1, 985), (1, 995), (1, 600)])
        r = r[TransferType.inpatientToInpatient]
        assert (r["hospitalizationsIn12Months"], r["hospitalizedIn12Months"]) == (1, 1)
        assert (r["hospitalizationsIn6Months"], r["hospitalizedIn6Months"]) == (1, 1)

    def test_ed_to_ip_anchors_on_to_admission(self, spark):
        # to admission at day 1000, so days 985 and 995 both count
        _, r = self._run(spark, [_transfer_row(TransferType.edToInpatient, 1, 999)], [(1, 985), (1, 995)])
        assert r[TransferType.edToInpatient]["hospitalizationsIn12Months"] == 2

    def test_ed_set_without_from_admission_columns(self, spark):
        # an edToInpatient set on its own: its from stays are ED visits, with no admission date, so get_transfers on
        # the op stays gives no fromADMSN_DT_DAY or fromADMSN_DT_MONTH; its rows never read them
        from cms.transfers import add_prior_hospitalization_info
        transfers_df = (spark.createDataFrame([_transfer_row(TransferType.edToInpatient, 1, 999)], schema=_FIRST_ADMISSION_SCHEMA)
                        .drop("fromADMSN_DT_DAY", "fromADMSN_DT_MONTH"))
        ip_df = spark.createDataFrame([(1, 985, 1), (1, 995, 1)],
                                      "DSYSRTKY int, THRU_DT_DAY int, shortTermInpatientOrganization int")
        assert add_prior_hospitalization_info(transfers_df, ip_df).first()["hospitalizationsIn12Months"] == 2

    def test_union_matches_each_set(self, spark):
        rows = [_transfer_row(TransferType.inpatientToInpatient, 1, 999), _transfer_row(TransferType.edToInpatient, 2, 999)]
        ip_days = [(1, 985), (1, 995), (2, 985), (2, 995)]
        transfers_df, union = self._run(spark, rows, ip_days)
        assert union[TransferType.inpatientToInpatient]["hospitalizationsIn12Months"] == 1
        assert union[TransferType.edToInpatient]["hospitalizationsIn12Months"] == 2
        for row in rows:
            _, single = self._run(spark, [row], ip_days)
            assert union[row["transferType"]].asDict() == single[row["transferType"]].asDict()
            # the input columns come back unchanged and the un-prefixed ones the wrapper added are gone
            assert {c: union[row["transferType"]][c] for c in transfers_df.columns} == row
        assert not {"DSYSRTKY", "CLAIMNO", "ffsFirstMonth", "ADMSN_DT_DAY", "ADMSN_DT_MONTH"} & set(union[TransferType.edToInpatient].asDict())

    def test_admission_in_both_sets_counted_once(self, spark):
        # claim 12 is the to stay of an ED->IP transfer and the from stay of an IP->IP transfer onward
        rows = [_transfer_row(TransferType.edToInpatient, 1, 999),
                _transfer_row(TransferType.inpatientToInpatient, 1, 1006, fromCLAIMNO=12, fromADMSN_DT_DAY=1000,
                              toCLAIMNO=13)]
        _, r = self._run(spark, rows, [(1, 985)])
        assert r[TransferType.edToInpatient]["hospitalizationsIn12Months"] == 1
        assert r[TransferType.inpatientToInpatient]["hospitalizationsIn12Months"] == 1

    def test_insufficient_ffs_coverage_returns_null(self, spark):
        # 5 months of coverage on the first admission's side, 99 on the other side
        rows = [_transfer_row(TransferType.inpatientToInpatient, 1, 999, fromffsFirstMonth=95),
                _transfer_row(TransferType.edToInpatient, 2, 999, toffsFirstMonth=95)]
        _, r = self._run(spark, rows, [(1, 985), (2, 985)])
        for transferType in (TransferType.inpatientToInpatient, TransferType.edToInpatient):
            assert r[transferType]["hospitalizationsIn12Months"] is None
            assert r[transferType]["hospitalizationsIn6Months"] is None

    def _ed_inputs(self, spark):
        return (spark.createDataFrame([_transfer_row(TransferType.edToInpatient, 1, 999)], schema=_FIRST_ADMISSION_SCHEMA),
                spark.createDataFrame([(1, 985, 1)], "DSYSRTKY int, THRU_DT_DAY int, shortTermInpatientOrganization int"))

    def test_missing_transferType_raises(self, spark):
        from cms.transfers import add_prior_hospitalization_info
        transfers_df, ip_df = self._ed_inputs(spark)
        with pytest.raises(ValueError, match="transferType"):
            add_prior_hospitalization_info(transfers_df.drop("transferType"), ip_df)

    def test_second_call_raises(self, spark):
        from cms.transfers import add_prior_hospitalization_info
        transfers_df, ip_df = self._ed_inputs(spark)
        transfers_df = add_prior_hospitalization_info(transfers_df, ip_df)
        with pytest.raises(ValueError, match="already has"):
            add_prior_hospitalization_info(transfers_df, ip_df)


class TestAddComorbidityInfoTransfers:

    _DGNS_SCHEMA = StructType([StructField("DSYSRTKY", IntegerType(), True),
                               StructField("THRU_DT_DAY", IntegerType(), True)] +
                              [StructField(f"ICD_DGNS_CD{i}", StringType(), True) for i in range(1, 26)])

    def _rows(self, *transferTypes, **overrides):
        # well past ICD10 start so the 360-day lookback is complete; beneficiary i+1 for the i-th transfer
        from utilities import icd10Day
        return [_transfer_row(t, i + 1, icd10Day + 1000, **overrides) for i, t in enumerate(transferTypes)]

    def _inputs(self, spark, rows, extra_ip_rows=()):
        # per beneficiary, all inpatient: CHF 100 days before the from discharge (in every lookback, and a prior
        # hospitalization) and the to stay's claim, stroke principal with an MI secondary; an IP->IP from stay adds
        # its own claim, stroke principal with a chronic pulmonary secondary (the ED visit is outpatient)
        ip_rows = list(extra_ip_rows)
        for r in rows:
            b, fromThru = r["fromDSYSRTKY"], r["fromTHRU_DT_DAY"]
            ip_rows += [{"DSYSRTKY": b, "THRU_DT_DAY": fromThru - 100, "ICD_DGNS_CD1": "I500"},
                        {"DSYSRTKY": b, "THRU_DT_DAY": r["toTHRU_DT_DAY"], "ICD_DGNS_CD1": "I639", "ICD_DGNS_CD2": "I210"}]
            if r["transferType"] == TransferType.inpatientToInpatient:
                ip_rows.append({"DSYSRTKY": b, "THRU_DT_DAY": fromThru, "ICD_DGNS_CD1": "I639", "ICD_DGNS_CD2": "J449"})
        return (spark.createDataFrame(rows, schema=_FIRST_ADMISSION_SCHEMA),
                spark.createDataFrame(ip_rows, schema=self._DGNS_SCHEMA).withColumn("shortTermInpatientOrganization", F.lit(1)),
                spark.createDataFrame([], schema=self._DGNS_SCHEMA))

    def _run(self, spark, rows, extra_ip_rows=(), **kwargs):
        from cms.transfers import add_comorbidity_info
        result = add_comorbidity_info(*self._inputs(spark, rows, extra_ip_rows), **kwargs).collect()
        assert len(result) == len(rows)
        return {r["transferType"]: r for r in result}

    def test_ip_to_ip_reads_the_from_stay(self, spark):
        r = self._run(spark, self._rows(TransferType.inpatientToInpatient))[TransferType.inpatientToInpatient]
        assert r["hospitalizationsIn12Months"] == 1
        assert r["congestiveHeartFailure"] == 1
        assert r["chronicPulmonary"] == 1  # the from stay's secondary
        assert r["cerebrovascular"] == 0  # the from stay's principal is the admission reason
        assert r["myocardialInfraction"] == 0  # the to stay comes after it

    def test_ed_to_ip_reads_the_to_stay(self, spark):
        r = self._run(spark, self._rows(TransferType.edToInpatient))[TransferType.edToInpatient]
        assert r["hospitalizationsIn12Months"] == 1
        assert r["congestiveHeartFailure"] == 1
        assert r["myocardialInfraction"] == 1  # the to stay's secondary
        assert r["cerebrovascular"] == 0  # the to stay's principal is the admission reason

    def test_union_matches_each_set(self, spark):
        rows = self._rows(TransferType.inpatientToInpatient, TransferType.edToInpatient)
        union = self._run(spark, rows)
        for row in rows:
            assert union[row["transferType"]].asDict() == self._run(spark, [row])[row["transferType"]].asDict()
        assert set(rows[0]) <= set(union[TransferType.edToInpatient].asDict())
        assert not {"DSYSRTKY", "CLAIMNO", "THRU_DT_DAY", "ffsFirstMonth"} & set(union[TransferType.edToInpatient].asDict())

    def test_short_ffs_coverage_nulls_flags(self, spark):
        # month 100 - ffsFirstMonth 95 = 5 months of coverage
        r = self._run(spark, self._rows(TransferType.inpatientToInpatient, fromffsFirstMonth=95))[TransferType.inpatientToInpatient]
        assert r["hospitalizationsIn12Months"] is None
        assert r["congestiveHeartFailure"] is None
        assert r["comorbidityIndex"] is None

    def test_missing_transferType_raises(self, spark):
        from cms.transfers import add_comorbidity_info
        transfers_df, ip_df, op_df = self._inputs(spark, self._rows(TransferType.edToInpatient))
        with pytest.raises(ValueError, match="transferType"):
            add_comorbidity_info(transfers_df.drop("transferType"), ip_df, op_df)
        with pytest.raises(ValueError, match="transferType"):
            add_comorbidity_info(transfers_df.drop("transferType"), ip_df, op_df, lookbackFromReceiving=True)

    def test_ip_to_ip_lookback_from_receiving_reads_both_stays(self, spark):
        r = self._run(spark, self._rows(TransferType.inpatientToInpatient),
                      lookbackFromReceiving=True)[TransferType.inpatientToInpatient]
        # anchored on the from admission: a count from the to admission would add the from stay, discharged the day before
        assert r["hospitalizationsIn12Months"] == 1
        assert r["congestiveHeartFailure"] == 1
        assert r["chronicPulmonary"] == 1  # the from stay's secondary
        assert r["myocardialInfraction"] == 1  # the to stay's secondary
        assert r["cerebrovascular"] == 0  # the principals of both stays are the episode's reason

    def test_ip_to_ip_lookback_from_receiving_moves_the_window(self, spark):
        # dementia 358 days before the from discharge, 364 before the to discharge
        rows = self._rows(TransferType.inpatientToInpatient)
        dementia = [{"DSYSRTKY": 1, "THRU_DT_DAY": rows[0]["fromTHRU_DT_DAY"] - 358, "ICD_DGNS_CD1": "F039"}]
        ip = TransferType.inpatientToInpatient
        assert self._run(spark, rows, dementia)[ip]["dementia"] == 1
        assert self._run(spark, rows, dementia, lookbackFromReceiving=True)[ip]["dementia"] == 0

    def test_lookback_from_receiving_leaves_ed_to_ip_unchanged(self, spark):
        rows = self._rows(TransferType.inpatientToInpatient, TransferType.edToInpatient)
        union = self._run(spark, rows, lookbackFromReceiving=True)
        assert union[TransferType.edToInpatient].asDict() == self._run(spark, rows)[TransferType.edToInpatient].asDict()
        for row in rows:
            single = self._run(spark, [row], lookbackFromReceiving=True)[row["transferType"]]
            assert union[row["transferType"]].asDict() == single.asDict()
        assert not {"DSYSRTKY", "CLAIMNO", "THRU_DT_DAY", "ffsFirstMonth", "principalFromDay"} & set(union[TransferType.edToInpatient].asDict())

    def test_lookback_from_receiving_gates_on_the_from_stay(self, spark):
        # month 100 - ffsFirstMonth 95 = 5 months of coverage, on the from side only or on the to side only
        ip = TransferType.inpatientToInpatient
        r = self._run(spark, self._rows(ip, fromffsFirstMonth=95), lookbackFromReceiving=True)[ip]
        assert (r["hospitalizationsIn12Months"], r["congestiveHeartFailure"], r["comorbidityIndex"]) == (None, None, None)
        r = self._run(spark, self._rows(ip, toffsFirstMonth=95), lookbackFromReceiving=True)[ip]
        assert (r["hospitalizationsIn12Months"], r["congestiveHeartFailure"]) == (1, 1)

    def test_after_prior_hospitalization_info_raises(self, spark):
        # add_comorbidity_info adds the prior hospitalization columns itself
        from cms.transfers import add_prior_hospitalization_info, add_comorbidity_info
        transfers_df, ip_df, op_df = self._inputs(spark, self._rows(TransferType.edToInpatient))
        transfers_df = add_prior_hospitalization_info(transfers_df, ip_df)
        with pytest.raises(ValueError, match="already has"):
            add_comorbidity_info(transfers_df, ip_df, op_df)


# ============================================================
# Test for the transfers-level add_days_at_home_info, which
# renames to* columns, delegates to base.add_days_at_home_info,
# then renames back.
# ============================================================

#the admissions in these tests sit on day ~1000, so this lastObservableDay leaves every window observed
_FULLY_OBSERVED_DAY = 100000


def _hha_periods_df(spark, rows):
    '''stays.get_hhaPeriods-shaped periods (DSYSRTKY, ADMSN_DT_DAY, THRU_DT_DAY), their first and last days visits.'''
    return spark.createDataFrame([(b, a, t, sorted({a, t})) for b, a, t in rows],
                                 "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int, hhaVisitDays array<int>")

def _date_of_day(day):
    '''The yyyymmdd int of a day number, the inverse of utilities.get_dayNumber.'''
    import datetime
    from utilities import daysInYearsPriorDict
    year = max(y for y, prior in daysInYearsPriorDict.items() if prior < day)
    return int((datetime.date(year, 1, 1) + datetime.timedelta(day - daysInYearsPriorDict[year] - 1)).strftime("%Y%m%d"))

_ED, _IP = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)

class TestAddDaysAtHomeInfoTransfers:

    def test_columns_added_and_to_prefix_restored(self, spark):
        # Minimal smoke test: the function should add homeDays90, homeDays365 etc.
        # AND preserve the to* column naming on the input columns. An edToInpatient set on its own: its first
        # inpatient admission is the to stay, and it has no from-side admission columns (an ED visit has none).
        from cms.transfers import add_days_at_home_info
        # The base implementation reads, from the first inpatient admission's side (the to stay here):
        # DSYSRTKY, CLAIMNO, ADMSN_DT_DAY, THRU_DT_DAY, 90DaysAfterAdmissionDateDead, 365DaysAfterAdmissionDateDead,
        # and DEATH_DT_DAY and STUS_CD from the to stay.
        transfers_schema = StructType([
            StructField("transferType", IntegerType(), True),
            StructField("toDSYSRTKY", IntegerType(), True),
            StructField("toCLAIMNO", IntegerType(), True),
            StructField("toADMSN_DT_DAY", IntegerType(), True),
            StructField("toTHRU_DT_DAY", IntegerType(), True),
            StructField("toDEATH_DT_DAY", IntegerType(), True),
            StructField("toSTUS_CD", IntegerType(), True),
            StructField("to90DaysAfterAdmissionDateDead", IntegerType(), True),
            StructField("to365DaysAfterAdmissionDateDead", IntegerType(), True),
        ])
        transfers_rows = [{
            "transferType": _ED, "toDSYSRTKY": 1, "toCLAIMNO": 1,
            "toADMSN_DT_DAY": 1000, "toTHRU_DT_DAY": 1005,
            "toDEATH_DT_DAY": None, "toSTUS_CD": 1,
            "to90DaysAfterAdmissionDateDead": 0,
            "to365DaysAfterAdmissionDateDead": 0,
        }]
        transfers_df = spark.createDataFrame(transfers_rows, schema=transfers_schema)
        small_schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("THRU_DT_DAY", IntegerType(), True),
        ])
        empty = spark.createDataFrame([], schema=small_schema)
        # lastObservableDay far past the admission day, so nothing is right-censored.
        result = add_days_at_home_info(transfers_df, empty, _hha_periods_df(spark, []), empty, empty, _FULLY_OBSERVED_DAY)
        # to* columns should still be named to* after the round-trip.
        for c in ("toDSYSRTKY", "toCLAIMNO", "toADMSN_DT_DAY", "toTHRU_DT_DAY",
                  "toDEATH_DT_DAY", "toSTUS_CD",
                  "to90DaysAfterAdmissionDateDead",
                  "to365DaysAfterAdmissionDateDead"):
            assert c in result.columns
        # Days-at-home columns added.
        for c in ("homeDays90", "homeDays365",
                  "homeDays90Group", "homeDays365Group",
                  "homeDaysIndependent90", "homeDaysIndependent365",
                  "homeDaysIndependent90Group", "homeDaysIndependent365Group"):
            assert c in result.columns
        # With no SNF/HHA/hosp/ip stays, los is 0 -> homeDays90 = 90, homeDays365 = 365.
        row = result.collect()[0]
        assert row["homeDays90"] == 90
        assert row["homeDays365"] == 365
        assert row["homeDays90Group"] == 3
        assert row["homeDays365Group"] == 3
        assert row["homeDaysIndependent365Group"] == 3

    def _days_at_home(self, spark, lastObservableDay, stus=1, death=None, dead90=0, dead365=0):
        """Run the transfers wrapper on one alive-at-discharge row admitted on day 1000, no facility stays."""
        from cms.transfers import add_days_at_home_info
        transfers_schema = StructType([
            StructField("transferType", IntegerType(), True),
            StructField("toDSYSRTKY", IntegerType(), True),
            StructField("toCLAIMNO", IntegerType(), True),
            StructField("toADMSN_DT_DAY", IntegerType(), True),
            StructField("toTHRU_DT_DAY", IntegerType(), True),
            StructField("toDEATH_DT_DAY", IntegerType(), True),
            StructField("toSTUS_CD", IntegerType(), True),
            StructField("to90DaysAfterAdmissionDateDead", IntegerType(), True),
            StructField("to365DaysAfterAdmissionDateDead", IntegerType(), True),
        ])
        rows = [{"transferType": _ED, "toDSYSRTKY": 1, "toCLAIMNO": 1, "toADMSN_DT_DAY": 1000, "toTHRU_DT_DAY": 1005,
                 "toDEATH_DT_DAY": death, "toSTUS_CD": stus,
                 "to90DaysAfterAdmissionDateDead": dead90, "to365DaysAfterAdmissionDateDead": dead365}]
        small_schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("THRU_DT_DAY", IntegerType(), True),
        ])
        empty = spark.createDataFrame([], schema=small_schema)
        result = add_days_at_home_info(spark.createDataFrame(rows, schema=transfers_schema),
                                       empty, _hha_periods_df(spark, []), empty, empty, lastObservableDay=lastObservableDay)
        return result.collect()[0]

    def test_truncated_window_is_null(self, spark):
        # Admitted on day 1000, data ends on day 1050: neither the 90- nor the 365-day window is observed.
        row = self._days_at_home(spark, lastObservableDay=1050)
        for c in ("homeDays90", "homeDays365", "homeDaysIndependent90", "homeDaysIndependent365"):
            assert row[c] is None
        for c in ("homeDays90Group", "homeDays365Group",
                  "homeDaysIndependent90Group", "homeDaysIndependent365Group"):
            assert row[c] is None
        # The underlying losAt* counts must be NULL too, not filled 0, since the window is unobserved.
        for c in ("losAtall90", "losAtall365", "losAtallMinusHha90", "losAtallMinusHha365"):
            assert row[c] is None

    def test_partially_truncated_window_nulls_only_the_longer_horizon(self, spark):
        # Data ends on day 1100, so the 90-day window closes inside it but the 365-day window does not.
        row = self._days_at_home(spark, lastObservableDay=1100)
        assert row["homeDays90"] == 90
        assert row["homeDaysIndependent90"] == 90
        assert row["homeDays365"] is None
        assert row["homeDaysIndependent365"] is None
        # observed 90-day window with no facility stay -> count filled 0; unobserved 365-day window -> NULL.
        assert row["losAtall90"] == 0
        assert row["losAtall365"] is None

    def test_window_ending_exactly_on_last_observable_day_is_observed(self, spark):
        row = self._days_at_home(spark, lastObservableDay=1090)
        assert row["homeDays90"] == 90

    def test_fully_observed_window_matches_uncensored_result(self, spark):
        row = self._days_at_home(spark, lastObservableDay=2000)
        assert row["homeDays90"] == 90
        assert row["homeDays365"] == 365
        assert row["losAtall90"] == 0
        assert row["losAtall365"] == 0

    def test_died_in_visit_is_0_even_when_window_is_truncated(self, spark):
        # STUS_CD==20 settles the outcome on the spot, no follow-up needed.
        row = self._days_at_home(spark, lastObservableDay=1050, stus=20)
        assert row["homeDays90"] == 0
        assert row["homeDays365"] == 0

    def test_death_inside_truncated_window_is_computed(self, spark):
        # Died on day 1030, so every day of the window that could count is already observed:
        # the recorded death makes even the truncated window complete, so losAt is 0 rather than NULL.
        row = self._days_at_home(spark, lastObservableDay=1050, death=1030, dead90=1, dead365=1)
        assert row["homeDays90"] == 31   # 1030 - 1000 + 1, minus 0 facility days
        assert row["homeDays365"] == 31
        assert row["losAtall90"] == 0
        assert row["losAtall365"] == 0

    def test_end_to_end_eight_columns_sufficient_with_extras_round_tripping(self, spark):
        # Stronger end-to-end check that:
        #   1. baseF.add_days_at_home_info reads only transferType and the eight documented to-prefixed
        #      columns of an edToInpatient set (DSYSRTKY, CLAIMNO, ADMSN_DT_DAY, THRU_DT_DAY, DEATH_DT_DAY,
        #      STUS_CD, 90DaysAfterAdmissionDateDead, 365DaysAfterAdmissionDateDead).
        #      If it consulted anything else, the AnalysisException would surface here.
        #   2. The losAtallMinusHha* (excludes HHA) vs losAtall* (includes HHA)
        #      distinction propagates correctly: HHA stays affect homeDaysIndependent*
        #      but not homeDays*.
        #   3. Arbitrary additional to-prefixed columns round-trip with their original
        #      names and values intact.
        from cms.transfers import add_days_at_home_info

        transfers_schema = StructType([
            StructField("transferType", IntegerType(), True),
            StructField("toDSYSRTKY", IntegerType(), True),
            StructField("toCLAIMNO", IntegerType(), True),
            StructField("toADMSN_DT_DAY", IntegerType(), True),
            StructField("toTHRU_DT_DAY", IntegerType(), True),
            StructField("toDEATH_DT_DAY", IntegerType(), True),
            StructField("toSTUS_CD", IntegerType(), True),
            StructField("to90DaysAfterAdmissionDateDead", IntegerType(), True),
            StructField("to365DaysAfterAdmissionDateDead", IntegerType(), True),
            # Extra to* columns baseF does NOT read; must round-trip unchanged.
            StructField("toORGNPINM", IntegerType(), True),
            StructField("toevt", IntegerType(), True),
        ])
        transfers_rows = [
            # Patient 1: alive, no prior stays anywhere.
            {"transferType": _ED, "toDSYSRTKY": 1, "toCLAIMNO": 11,
             "toADMSN_DT_DAY": 1000, "toTHRU_DT_DAY": 1005,
             "toDEATH_DT_DAY": None, "toSTUS_CD": 1,
             "to90DaysAfterAdmissionDateDead": 0,
             "to365DaysAfterAdmissionDateDead": 0,
             "toORGNPINM": 9001, "toevt": 1},
            # Patient 2: alive, 5-day SNF stay starting day 1010 (after to-discharge 1005).
            # SNF is in allMinusHha, so it shrinks both homeDays* and homeDaysIndependent*.
            {"transferType": _ED, "toDSYSRTKY": 2, "toCLAIMNO": 22,
             "toADMSN_DT_DAY": 1000, "toTHRU_DT_DAY": 1005,
             "toDEATH_DT_DAY": None, "toSTUS_CD": 1,
             "to90DaysAfterAdmissionDateDead": 0,
             "to365DaysAfterAdmissionDateDead": 0,
             "toORGNPINM": 9002, "toevt": 0},
            # Patient 3: alive, 7-day HHA stay starting day 1010. HHA is excluded
            # from allMinusHha but included in all, so it shrinks homeDaysIndependent*
            # but not homeDays*.
            {"transferType": _ED, "toDSYSRTKY": 3, "toCLAIMNO": 33,
             "toADMSN_DT_DAY": 1000, "toTHRU_DT_DAY": 1005,
             "toDEATH_DT_DAY": None, "toSTUS_CD": 1,
             "to90DaysAfterAdmissionDateDead": 0,
             "to365DaysAfterAdmissionDateDead": 0,
             "toORGNPINM": 9003, "toevt": 1},
        ]
        transfers_df = spark.createDataFrame(transfers_rows, schema=transfers_schema)

        small_schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("THRU_DT_DAY", IntegerType(), True),
        ])
        snf_df = spark.createDataFrame(
            [{"DSYSRTKY": 2, "ADMSN_DT_DAY": 1010, "THRU_DT_DAY": 1014}],
            schema=small_schema)
        hha_df = _hha_periods_df(spark, [(3, 1010, 1016)])
        empty = spark.createDataFrame([], schema=small_schema)
        result = add_days_at_home_info(transfers_df, snf_df, hha_df, empty, empty, _FULLY_OBSERVED_DAY)

        for c in ("toDSYSRTKY", "toCLAIMNO", "toADMSN_DT_DAY", "toTHRU_DT_DAY",
                  "toDEATH_DT_DAY", "toSTUS_CD",
                  "to90DaysAfterAdmissionDateDead",
                  "to365DaysAfterAdmissionDateDead",
                  "toORGNPINM", "toevt"):
            assert c in result.columns, f"missing input column {c}"
        for c in ("homeDays90", "homeDays365",
                  "homeDays90Group", "homeDays365Group",
                  "homeDaysIndependent90", "homeDaysIndependent365",
                  "homeDaysIndependent90Group", "homeDaysIndependent365Group"):
            assert c in result.columns, f"missing output column {c}"

        rows = {r["toDSYSRTKY"]: r for r in result.collect()}

        # Patient 1: no prior stays. losAt* = 0.
        assert rows[1]["homeDays90"] == 90
        assert rows[1]["homeDays365"] == 365
        assert rows[1]["homeDaysIndependent90"] == 90
        assert rows[1]["homeDaysIndependent365"] == 365

        # Patient 2: SNF (5 days). losAtallMinusHha90/365 = losAtall90/365 = 5.
        assert rows[2]["homeDays90"] == 85
        assert rows[2]["homeDays365"] == 360
        assert rows[2]["homeDaysIndependent90"] == 85
        assert rows[2]["homeDaysIndependent365"] == 360

        # Patient 3: HHA (7 days). losAtallMinusHha90/365 = 0; losAtall90/365 = 7.
        assert rows[3]["homeDays90"] == 90
        assert rows[3]["homeDays365"] == 365
        assert rows[3]["homeDaysIndependent90"] == 83
        assert rows[3]["homeDaysIndependent365"] == 358

        # Extra to* columns round-trip with original values.
        assert rows[1]["toORGNPINM"] == 9001 and rows[1]["toevt"] == 1
        assert rows[2]["toORGNPINM"] == 9002 and rows[2]["toevt"] == 0
        assert rows[3]["toORGNPINM"] == 9003 and rows[3]["toevt"] == 1


    # an episode from its first inpatient admission (Fonarow 2016's index hospital admission): an inpatientToInpatient
    # transfer's from stay, admitted on day 990 to 994, then the to stay 995 to 1000, both in the ip claims

    _STAY_COLUMNS = ("DSYSRTKY", "CLAIMNO", "ADMSN_DT_DAY", "THRU_DT_DAY", "DEATH_DT_DAY", "STUS_CD",
                     "90DaysAfterAdmissionDateDead", "365DaysAfterAdmissionDateDead")

    @staticmethod
    def _side(side, beneficiary, claim, admission, through, death=None, status=1, dead90=0, dead365=0):
        values = (beneficiary, claim, admission, through, death, status, dead90, dead365)
        return {side + c: v for c, v in zip(TestAddDaysAtHomeInfoTransfers._STAY_COLUMNS, values)}

    def _episodes(self, spark, rows, ipStays):
        '''add_days_at_home_info on transfers rows of both sides, ipStays the ip claims (beneficiary, admission,
        through), no other stay; the output rows by toCLAIMNO, and the output columns.'''
        from cms.transfers import add_days_at_home_info
        schema = StructType([StructField("transferType", IntegerType(), True)] +
                            [StructField(side + c, IntegerType(), True) for side in ("from", "to") for c in self._STAY_COLUMNS])
        transfers = spark.createDataFrame([{f.name: r.get(f.name) for f in schema.fields} for r in rows], schema=schema)
        stays = lambda rs: spark.createDataFrame(rs, "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
        result = add_days_at_home_info(transfers, stays([]), _hha_periods_df(spark, []), stays([]), stays(ipStays),
                                       _FULLY_OBSERVED_DAY)
        return {r["toCLAIMNO"]: r for r in result.collect()}, result.columns

    def _ipToIp(self, beneficiary=1, death=None, toStatus=1, fromDead90=0, toDead90=0):
        return {"transferType": _IP, **self._side("from", beneficiary, 11, 990, 994, death, 2, fromDead90),
                **self._side("to", beneficiary, 12, 995, 1000, death, toStatus, toDead90)}

    _IP_STAYS = [(1, 990, 994), (1, 995, 1000)]

    def test_inpatient_transfer_counts_both_stays_from_the_sending_admission(self, spark):
        rows, _ = self._episodes(spark, [self._ipToIp()], self._IP_STAYS)
        r = rows[12]
        assert (r["homeDays90"], r["homeDaysIndependent90"], r["90DaysFromADMSN_DT_DAY"]) == (79, 79, 1080)

    def test_inpatient_transfer_reads_the_sending_admissions_mortality_flags(self, spark):
        #dead on day 1082: after the window from the sending admission (990-1079), inside one from the receiving (995-1084)
        rows, _ = self._episodes(spark, [self._ipToIp(death=1082, fromDead90=0, toDead90=1)], self._IP_STAYS)
        assert rows[12]["homeDays90"] == 79

    def test_death_in_the_receiving_stay_gives_0(self, spark):
        rows, _ = self._episodes(spark, [self._ipToIp(death=1000, toStatus=20, fromDead90=1, toDead90=1)], self._IP_STAYS)
        assert (rows[12]["homeDays90"], rows[12]["homeDays365"]) == (0, 0)

    def test_union_each_type_from_its_first_admission(self, spark):
        #an edToInpatient transfer of beneficiary 2 counts from its to stay, 995 to 1000, the ED visit having no admission
        ed = {"transferType": _ED, **self._side("from", 2, 21, None, 994), **self._side("to", 2, 22, 995, 1000)}
        rows, columns = self._episodes(spark, [self._ipToIp(), ed], self._IP_STAYS + [(2, 995, 1000)])
        assert (rows[12]["homeDays90"], rows[22]["homeDays90"]) == (79, 84)
        #the from and to columns come back as they went in, and none of the un-prefixed ones it read is left
        assert {c: rows[22][c] for c in ed} == ed
        assert not set(self._STAY_COLUMNS) & set(columns)

    def test_needs_transferType(self, spark):
        from cms.transfers import add_days_at_home_info
        schema = StructType([StructField(side + c, IntegerType(), True) for side in ("from", "to") for c in self._STAY_COLUMNS])
        transfers = spark.createDataFrame([{f.name: self._ipToIp()[f.name] for f in schema.fields}], schema=schema)
        empty = spark.createDataFrame([], "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
        with pytest.raises(ValueError, match="transferType"):
            add_days_at_home_info(transfers, empty, _hha_periods_df(spark, []), empty, empty, _FULLY_OBSERVED_DAY)


class TestTransfersOnLookups:
    # cms.utilities.get_lookups in place of the full bases changes no result; a reader that starts needing a column
    # not in lookupColumns fails here

    _BASE_SCHEMA = StructType([StructField(c, IntegerType(), True) for c in ("DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY")] +
                              [StructField(f"ICD_DGNS_CD{i}", StringType(), True) for i in range(1, 26)] +
                              [StructField("EXTRA", StringType(), True), StructField("shortTermInpatientOrganization", IntegerType(), True)])

    def _inputs(self, spark):
        # one transfer of each type (beneficiaries 1, 2); every beneficiary, 99 (no transfer) included, has an inpatient
        # CHF claim 100 days before the from discharge, outpatient COPD claims 50 and 40 days before it (an outpatient
        # code counts on 2 claims), and a SNF/HHA/hospice stay after the to admission (HHA visits on its first and last
        # day); the full bases also carry a column no reader uses
        from utilities import icd10Day
        fromThru = icd10Day + 1000
        transfers = spark.createDataFrame([_transfer_row(TransferType.inpatientToInpatient, 1, fromThru),
                                           _transfer_row(TransferType.edToInpatient, 2, fromThru)],
                                          schema=_FIRST_ADMISSION_SCHEMA)
        def base(rows):
            return spark.createDataFrame([(b, adm, thru) + tuple(dgns) + (None,) * (25 - len(dgns)) + ("x", 1)
                                          for b, adm, thru, dgns in rows], schema=self._BASE_SCHEMA)
        beneficiaries = (1, 2, 99)
        stay = [(b, fromThru + 10, fromThru + 20, []) for b in beneficiaries]
        cmsDFS = {"ipBase":   base([(b, fromThru - 105, fromThru - 100, ["I500"]) for b in beneficiaries]),
                  "opBase":   base([(b, None, fromThru - d, ["J449"]) for b in beneficiaries for d in (50, 40)]),
                  "snfBase":  base(stay), "hospBase": base(stay),
                  "hhaBase": spark.createDataFrame([(b, b, _date_of_day(fromThru + 20), fromThru + 20, 1, "x") for b in beneficiaries],
                                                   "DSYSRTKY int, CLAIMNO int, THRU_DT int, THRU_DT_DAY int, STUS_CD int, EXTRA string"),
                  "hhaRevenue": spark.createDataFrame([(b, b, _date_of_day(fromThru + 20), 551, _date_of_day(fromThru + d), "x")
                                                      for b in beneficiaries for d in (10, 20)],
                                                     "DSYSRTKY int, CLAIMNO int, THRU_DT int, REV_CNTR int, REV_DT int, EXTRA string")}
        return transfers, cmsDFS

    def _lookups(self, transfers, cmsDFS):
        from cms.transfers import get_lookups
        return get_lookups(transfers, cmsDFS)

    def _byType(self, df):
        return {r["transferType"]: r.asDict() for r in df.collect()}

    def test_keeps_the_transfer_patients(self, spark):
        transfers, cmsDFS = self._inputs(spark)
        for k, df in self._lookups(transfers, cmsDFS).items():
            assert {r["DSYSRTKY"] for r in df.collect()} == {1, 2}, k

    def test_comorbidities(self, spark):
        from cms.transfers import add_comorbidity_info
        transfers, cmsDFS = self._inputs(spark)
        lookups = self._lookups(transfers, cmsDFS)
        full = self._byType(add_comorbidity_info(transfers, cmsDFS["ipBase"], cmsDFS["opBase"]))
        assert self._byType(add_comorbidity_info(transfers, lookups["ipBase"], lookups["opBase"])) == full
        # the lookbacks found the claims, so the comparison is not between two empty results
        for r in full.values():
            assert (r["hospitalizationsIn12Months"], r["congestiveHeartFailure"], r["chronicPulmonary"]) == (1, 1, 1)

    def _with_days_at_home_columns(self, transfers):
        # the columns add_days_at_home_info reads besides those of _FIRST_ADMISSION_SCHEMA, alive at discharge
        return transfers.withColumns({"toDEATH_DT_DAY": F.lit(None).cast("int"), "toSTUS_CD": F.lit(1),
                                      **{f"{side}{n}DaysAfterAdmissionDateDead": F.lit(0)
                                         for side in ("from", "to") for n in (90, 365)}})

    def test_days_at_home(self, spark):
        from cms.transfers import add_days_at_home_info
        transfers, cmsDFS = self._inputs(spark)
        transfers = self._with_days_at_home_columns(transfers)
        lookups = self._lookups(transfers, cmsDFS)
        def run(bases):
            return self._byType(add_days_at_home_info(transfers, bases["snfBase"], bases["hhaPeriods"], bases["hospBase"],
                                                      bases["ipBase"], _FULLY_OBSERVED_DAY))
        from cms.stays import get_hhaPeriods
        full = run({**cmsDFS, "hhaPeriods": get_hhaPeriods(cmsDFS)})
        assert run(lookups) == full
        # the stays after the admission were counted
        for r in full.values():
            assert r["homeDays90"] < 90

    def test_non_acute_ip_claims_count_only_in_days_at_home(self, spark):
        # each patient also has 2 claims at a long term care (or rehab, psychiatric, children's) hospital: an MI 50 days
        # before the from discharge, neither a hospitalization nor a comorbidity, and a stay after the to discharge,
        # days away from home
        from utilities import icd10Day
        from cms.transfers import add_comorbidity_and_days_at_home_info
        transfers, cmsDFS = self._inputs(spark)
        transfers = self._with_days_at_home_columns(transfers)
        fromThru = icd10Day + 1000
        nonAcute = spark.createDataFrame([(b, adm, thru, dgns) + (None,) * 24 + ("x", 0)
                                          for b in (1, 2) for adm, thru, dgns in [(fromThru - 55, fromThru - 50, "I210"),
                                                                                  (fromThru + 30, fromThru + 40, None)]],
                                         schema=self._BASE_SCHEMA)
        def run(ipBase):
            bases = {**cmsDFS, "ipBase": ipBase}
            return self._byType(add_comorbidity_and_days_at_home_info(transfers, self._lookups(transfers, bases),
                                                                      _FULLY_OBSERVED_DAY))
        acute, withNonAcute = run(cmsDFS["ipBase"]), run(cmsDFS["ipBase"].unionByName(nonAcute))
        for t, r in withNonAcute.items():
            assert (r["hospitalizationsIn12Months"], r["myocardialInfraction"]) == (1, 0)
            assert r["homeDays90"] < acute[t]["homeDays90"]

    @pytest.mark.parametrize("lookbackFromReceiving", [False, True])
    def test_comorbidity_and_days_at_home_matches_the_two_calls(self, spark, lookbackFromReceiving):
        from cms.transfers import add_comorbidity_info, add_days_at_home_info, add_comorbidity_and_days_at_home_info
        transfers, cmsDFS = self._inputs(spark)
        transfers = self._with_days_at_home_columns(transfers)
        lookups = self._lookups(transfers, cmsDFS)
        both = add_comorbidity_info(transfers, lookups["ipBase"], lookups["opBase"], lookbackFromReceiving=lookbackFromReceiving)
        both = add_days_at_home_info(both, lookups["snfBase"], lookups["hhaPeriods"], lookups["hospBase"], lookups["ipBase"],
                                     _FULLY_OBSERVED_DAY)
        bundle = self._byType(add_comorbidity_and_days_at_home_info(transfers, lookups, _FULLY_OBSERVED_DAY,
                                                                    lookbackFromReceiving=lookbackFromReceiving))
        assert bundle == self._byType(both)
        # both steps found their claims, so the comparison is not between two empty results
        for r in bundle.values():
            assert (r["congestiveHeartFailure"], r["chronicPulmonary"]) == (1, 1)
            assert r["homeDays90"] < 90


# ============================================================
# End-to-end pipeline: raw ipBase + ipRevenue rows through the
# REAL revenue + get_stays chain into get_transfers.
#
# Distinct from TestGetTransfersFromSingleProviderStays above,
# which builds the stays DF by directly joining a per-claim
# ed/ct/mri flags DF into baseDF and skips:
#   - get_revenue_info -> get_revenue_summary -> get_claims
#   - propagate_stay_info / get_unique_stays
#   - add_provider_revenue_info (window sums over real flags)
#
# The helper deliberately runs only the dates + revenue +
# get_stays + provider_revenue_info chain. The clinical
# condition enrichers (add_septicShock, add_ishStroke, add_tpa,
# add_evt, ...) are already exercised end-to-end in test_base.py
# and test_stays.py and don't need to be retested here -- adding
# them to this helper produces a logical plan deep enough to
# saturate the catalyst optimizer at the default JVM heap.
# ============================================================

def _ip_base_row(dsysrtky, claimno, admsn_dt, thru_dt):
    """Minimal ipBase row. ORGNPINM is injected by the helper since each
    stays DF is built per-provider. PROVIDER defaults to "P1" so all rows
    for the same beneficiary/admission share the propagate_stay_info
    partition key (DSYSRTKY, PROVIDER, ORGNPINM, ADMSN_DT_DAY)."""
    return {
        "DSYSRTKY": dsysrtky,
        "CLAIMNO": claimno,
        "PROVIDER": "P1",
        "ADMSN_DT": admsn_dt,
        "THRU_DT": thru_dt,
    }


def _ip_rev_row(dsysrtky, claimno, thru_dt, rev_cntr=100):
    """Minimal ipRevenue row. REV_CNTR=100 by default falls outside every
    revenue range (ED 450-459, ICU 200-209, CT 350-359, MRI 610-619), so
    rows that don't care about revenue contribute 0 to every flag."""
    return {"DSYSRTKY": dsysrtky, "CLAIMNO": claimno,
            "THRU_DT": thru_dt, "REV_CNTR": rev_cntr}


def _real_pipeline_stays_for_provider(spark, *, orgnpinm, sysid, fips, state_fips,
                                      base_rows, rev_rows):
    """Build a stays DataFrame for ONE provider by running the revenue +
    get_stays chain from raw ipBase + ipRevenue rows.

    Stages, matching production for the integration links not otherwise
    covered by test_base.py / test_stays.py:
        1. ipBase -> add_through_date_info, add_admission_date_info("ip")
        2. ipRevenue -> get_revenue_info(inClaim=True) -> revenue summary
        3. get_stays(base, summary, "ip") -- get_claims + propagate_stay_info
           + get_unique_stays
        4. add_provider_revenue_info
        5. Tag with providerSysId / providerFIPS / providerStateFIPS so the
           downstream dyadVi / dyadAcrossCounties / dyadAcrossStates branches
           in get_transfers have inputs to read.

    base_rows: list of _ip_base_row dicts. ORGNPINM is injected by this
        helper (not by the caller) so a single provider's rows share an NPI.
    rev_rows: list of _ip_rev_row dicts. Caller must provide one rev row per
        base CLAIMNO (the left join in get_claims would otherwise leave
        revenue flags NULL, breaking add_provider_revenue_info's window sums).
    """
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info
    from cms.revenue import get_revenue_info
    from cms.stays import get_stays, add_provider_revenue_info

    base_rows = [dict(r, ORGNPINM=orgnpinm) for r in base_rows]
    baseDF = _make_real_claim_df(spark, "ipBase", base_rows)
    baseDF = add_through_date_info(baseDF)
    baseDF = add_admission_date_info(baseDF, "ip")

    revDF = _make_real_claim_df(spark, "ipRevenue", rev_rows)
    summary = get_revenue_info(revDF, inClaim=True)
    staysDF = get_stays(baseDF, summary, claimType="ip")
    staysDF = add_provider_revenue_info(staysDF)

    staysDF = (staysDF
               .withColumn("providerSysId", F.lit(sysid).cast("int"))
               .withColumn("providerFIPS", F.lit(fips).cast("string"))
               .withColumn("providerStateFIPS", F.lit(state_fips).cast("string")))
    return staysDF


class TestEndToEndBaseToTransfersPipeline:
    """Full-chain tests: raw ipBase + ipRevenue rows -> get_transfers.
    Complements TestGetTransfersFromSingleProviderStays, which bypasses the
    real revenue summarization (get_revenue_info -> get_revenue_summary ->
    get_claims) and the propagate_stay_info / get_unique_stays dedup step."""

    FROM_NPI = 100
    TO_NPI = 200

    def _from_stays(self, spark, base_rows, rev_rows):
        return _real_pipeline_stays_for_provider(
            spark, orgnpinm=self.FROM_NPI, sysid=7,
            fips="01001", state_fips="01",
            base_rows=base_rows, rev_rows=rev_rows,
        )

    def _to_stays(self, spark, base_rows, rev_rows):
        return _real_pipeline_stays_for_provider(
            spark, orgnpinm=self.TO_NPI, sysid=8,
            fips="01003", state_fips="02",
            base_rows=base_rows, rev_rows=rev_rows,
        )

    def test_revenue_pipeline_propagates_to_transfer(self, spark):
        # ED flag on a from-side ipRevenue row (REV_CNTR=455) must traverse
        # get_revenue_info -> get_revenue_summary -> get_claims ->
        # propagate_stay_info -> get_unique_stays -> add_provider_revenue_info
        # -> get_transfers, and land as fromed=1 / fromproviderEdVol=1.
        from cms.transfers import get_transfers
        from_df = self._from_stays(
            spark,
            base_rows=[_ip_base_row(1, 11, 20200110, 20200115)],
            rev_rows=[_ip_rev_row(1, 11, 20200115, rev_cntr=455)],
        )
        to_df = self._to_stays(
            spark,
            base_rows=[_ip_base_row(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromed"] == 1
        assert r["toed"] == 0
        assert r["fromproviderEdVol"] == 1
        assert r["fromproviderEdMean"] == pytest.approx(1.0)
        assert r["toproviderEdVol"] == 0

    def test_multi_claim_stay_uses_final_discharge_for_transfer(self, spark):
        # Regression test for commit 7eb53f1 (get_unique_stays picks
        # max(THRU_DT_DAY), not min(CLAIMNO)).
        # From-side: TWO ipBase claims for the SAME stay (same DSYSRTKY,
        # PROVIDER, ORGNPINM, ADMSN_DT). The interim claim has the SMALLER
        # CLAIMNO (50) and the EARLIER THRU_DT (20200112). The final claim
        # has the LARGER CLAIMNO (9999) and the LATER THRU_DT (20200120).
        # To-stay admits 20200121 (1 day after the FINAL discharge, 9 days
        # after the interim).
        #   Old min(CLAIMNO) rule -> interim row wins -> 9-day gap -> 0 transfers.
        #   New max(THRU_DT_DAY) rule -> final row wins -> 1-day gap -> 1 transfer.
        from cms.transfers import get_transfers
        from_df = self._from_stays(
            spark,
            base_rows=[
                _ip_base_row(1, 50, 20200110, 20200112),
                _ip_base_row(1, 9999, 20200110, 20200120),
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112),
                _ip_rev_row(1, 9999, 20200120),
            ],
        )
        to_df = self._to_stays(
            spark,
            base_rows=[_ip_base_row(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromCLAIMNO"] == 9999  # the FINAL (max THRU_DT_DAY) row
        assert r["fromTHRU_DT"] == 20200120
        assert r["fromTHRU_DT_YEAR"] == 2020

    def test_dyad_aggregation_with_multiple_destinations(self, spark):
        # 4 patients all leave hospital 100 in 2020: 3 go to hospital 200,
        # 1 goes to hospital 300. Verifies node/dyad partitioning when a
        # sending hospital has multiple destinations -- the existing
        # TestGetTransfersFromSingleProviderStays only covers a single
        # destination.
        #   nodeOutVol(100, 2020) = 4 on every row
        #   dyadTransferVol(100->200) = 3,  dyadProportionTransfersOut = 0.75
        #   dyadTransferVol(100->300) = 1,  dyadProportionTransfersOut = 0.25
        #   nodeHhi(100, 2020) = 0.75^2 + 0.25^2 = 0.625
        from cms.transfers import get_transfers
        from_df = self._from_stays(
            spark,
            base_rows=[
                _ip_base_row(1, 11, 20200110, 20200115),
                _ip_base_row(2, 12, 20200210, 20200215),
                _ip_base_row(3, 13, 20200310, 20200315),
                _ip_base_row(4, 14, 20200410, 20200415),
            ],
            rev_rows=[
                _ip_rev_row(1, 11, 20200115),
                _ip_rev_row(2, 12, 20200215),
                _ip_rev_row(3, 13, 20200315),
                _ip_rev_row(4, 14, 20200415),
            ],
        )
        to_b = _real_pipeline_stays_for_provider(
            spark, orgnpinm=200, sysid=8, fips="01003", state_fips="02",
            base_rows=[
                _ip_base_row(1, 21, 20200115, 20200120),
                _ip_base_row(2, 22, 20200215, 20200220),
                _ip_base_row(3, 23, 20200315, 20200320),
            ],
            rev_rows=[
                _ip_rev_row(1, 21, 20200120),
                _ip_rev_row(2, 22, 20200220),
                _ip_rev_row(3, 23, 20200320),
            ],
        )
        to_c = _real_pipeline_stays_for_provider(
            spark, orgnpinm=300, sysid=9, fips="01005", state_fips="03",
            base_rows=[_ip_base_row(4, 24, 20200415, 20200420)],
            rev_rows=[_ip_rev_row(4, 24, 20200420)],
        )
        to_df = to_b.unionByName(to_c)

        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 4
        for r in result:
            assert r["nodeOutVol"] == 4
            assert r["nodeHhi"] == pytest.approx(0.625)
        by_to = {200: [], 300: []}
        for r in result:
            by_to[r["toORGNPINM"]].append(r)
        assert len(by_to[200]) == 3
        assert len(by_to[300]) == 1
        for r in by_to[200]:
            assert r["dyadTransferVol"] == 3
            assert r["dyadProportionTransfersOut"] == pytest.approx(0.75)
            assert r["dyadProportionTransfersIn"] == pytest.approx(1.0)
        for r in by_to[300]:
            assert r["dyadTransferVol"] == 1
            assert r["dyadProportionTransfersOut"] == pytest.approx(0.25)
            assert r["dyadProportionTransfersIn"] == pytest.approx(1.0)

    def test_propagate_stay_info_max_across_claims_within_stay(self, spark):
        # propagate_stay_info should max() the ICU flag across all claims of
        # the same stay. Setup: the SURVIVING (final) claim has REV_CNTR=100
        # (no icu); the DROPPED interim claim has REV_CNTR=200 (icu range).
        # Without propagation, the surviving stay would have icu=0; with
        # propagation it carries icu=1 from the interim sibling. The
        # transfer to hospital B should see fromicu=1.
        from cms.transfers import get_transfers
        from_df = self._from_stays(
            spark,
            base_rows=[
                _ip_base_row(1, 50, 20200110, 20200112),     # interim
                _ip_base_row(1, 9999, 20200110, 20200120),   # final (survives)
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112, rev_cntr=200),   # ICU on the interim
                _ip_rev_row(1, 9999, 20200120, rev_cntr=100), # no ICU on the final
            ],
        )
        to_df = self._to_stays(
            spark,
            base_rows=[_ip_base_row(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromCLAIMNO"] == 9999  # final row survived the dedup
        # If propagate_stay_info ran, icu was maxed onto the surviving row.
        assert r["fromicu"] == 1


# ============================================================
# Chunked end-to-end pipelines: each test class below adds ONE
# condition-specific base enricher group (~5 enricher calls,
# including the two date enrichers) on top of get_revenue_info
# -> get_stays -> get_transfers. Each helper rebuilds from raw
# ipBase rows so its catalyst plan stays shallow enough not to
# saturate the optimizer.
#
# Helpers that touch the 25-element array columns dgnsCodeAll /
# prcdrCodeAll (used by add_septicShock / add_tpa / add_evt)
# pay an extra round-trip through Parquet at the baseDF
# boundary -- the arrays_overlap / filter expressions on those
# columns + propagate_stay_info + get_transfers produce a plan
# catalyst can't process even at large heap, and
# localCheckpoint(eager=True) is not enough to break the
# lineage cleanly. The ishStroke chunk uses only scalar
# PRNCPAL_DGNS_CD / DRG_CD inputs and a single
# localCheckpoint suffices.
#
# Together the four classes cover the clinical enricher chain
# production uses for stroke / septic-shock transfer analyses.
# ============================================================

def _ip_base_row_with_codes(dsysrtky, claimno, admsn_dt, thru_dt, *,
                            prncpal_dgns_cd=None, drg_cd=None,
                            icd_dgns_cd1=None, icd_prcdr_cd1=None):
    """ipBase row with the optional code columns the clinical enrichers read.
    Distinct from _ip_base_row so the simpler revenue-only / multi-claim /
    dyad / propagate tests above keep their tight row shape."""
    return {
        "DSYSRTKY": dsysrtky,
        "CLAIMNO": claimno,
        "PROVIDER": "P1",
        "ADMSN_DT": admsn_dt,
        "THRU_DT": thru_dt,
        "PRNCPAL_DGNS_CD": prncpal_dgns_cd,
        "DRG_CD": drg_cd,
        "ICD_DGNS_CD1": icd_dgns_cd1,
        "ICD_PRCDR_CD1": icd_prcdr_cd1,
    }


def _setup_base_and_revenue(spark, *, orgnpinm, base_rows, rev_rows):
    """Shared head of each chunked pipeline: build baseDF with dates and
    revenue summary. Returns (baseDF_after_dates, revenue_summary). Caller
    adds its condition-specific enrichers in between."""
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info
    from cms.revenue import get_revenue_info

    base_rows = [dict(r, ORGNPINM=orgnpinm) for r in base_rows]
    baseDF = _make_real_claim_df(spark, "ipBase", base_rows)
    baseDF = add_through_date_info(baseDF)
    baseDF = add_admission_date_info(baseDF, "ip")
    revDF = _make_real_claim_df(spark, "ipRevenue", rev_rows)
    summary = get_revenue_info(revDF, inClaim=True)
    return baseDF, summary


def _tag_provider_attrs(staysDF, sysid, fips, state_fips):
    """Attach the provider attributes that get_transfers' dyad chain reads
    (dyadVi -> providerSysId, dyadAcrossCounties -> providerFIPS,
    dyadAcrossStates -> providerStateFIPS)."""
    return (staysDF
            .withColumn("providerSysId", F.lit(sysid).cast("int"))
            .withColumn("providerFIPS", F.lit(fips).cast("string"))
            .withColumn("providerStateFIPS", F.lit(state_fips).cast("string")))


# ============================================================
# Septic shock chunk: dates + dgnsCodeAll + add_septicShock
# -> get_stays -> add_provider_septic_shock_info -> get_transfers
# ============================================================

def _run_septic_shock_stays_for_provider(spark, *, orgnpinm, sysid, fips, state_fips,
                                         base_rows, rev_rows):
    from cms.base import add_dgnsCodeAll, add_septicShock
    from cms.stays import get_stays, add_provider_septic_shock_info

    baseDF, summary = _setup_base_and_revenue(
        spark, orgnpinm=orgnpinm, base_rows=base_rows, rev_rows=rev_rows)
    baseDF = add_dgnsCodeAll(baseDF)
    baseDF = add_septicShock(baseDF)
    # dgnsCodeAll's 25-element-array + arrays_overlap expression saturates
    # catalyst when combined with propagate_stay_info + get_transfers. Write
    # baseDF to Parquet and read it back: this is the most reliable way to
    # cut catalyst lineage cleanly. localCheckpoint(eager=True) is not
    # enough -- the optimizer still walks the array expression somehow.
    import tempfile, shutil, os as _os
    tmpdir = tempfile.mkdtemp(prefix="septic_base_")
    parquet_path = _os.path.join(tmpdir, "base.parquet")
    baseDF.drop("dgnsCodeAll").write.mode("overwrite").parquet(parquet_path)
    baseDF = spark.read.parquet(parquet_path)

    staysDF = get_stays(baseDF, summary, claimType="ip")
    staysDF = add_provider_septic_shock_info(staysDF)
    return _tag_provider_attrs(staysDF, sysid, fips, state_fips)


class TestSepticShockPipeline:
    """End-to-end: ICD_DGNS_CD1='R6521' on a base claim flows through
    add_dgnsCodeAll -> add_septicShock -> propagate_stay_info ->
    add_provider_septic_shock_info -> get_transfers."""

    FROM_NPI = 100
    TO_NPI = 200

    def _from(self, spark, base_rows, rev_rows):
        return _run_septic_shock_stays_for_provider(
            spark, orgnpinm=self.FROM_NPI, sysid=7,
            fips="01001", state_fips="01",
            base_rows=base_rows, rev_rows=rev_rows)

    def _to(self, spark, base_rows, rev_rows):
        return _run_septic_shock_stays_for_provider(
            spark, orgnpinm=self.TO_NPI, sysid=8,
            fips="01003", state_fips="02",
            base_rows=base_rows, rev_rows=rev_rows)

    def test_septic_shock_flag_propagates_to_transfer(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               icd_dgns_cd1="R6521")],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromsepticShock"] == 1
        assert r["tosepticShock"] == 0
        assert r["fromproviderSepticShockAnnualVolume"] == 1
        assert r["toproviderSepticShockAnnualVolume"] == 0

    def test_provider_volume_aggregates_across_patients_in_year(self, spark):
        # 3 patients at hospital 100 in 2020: patients 1 & 2 are R6521 (septic
        # shock), patient 3 is not. Each transfers to hospital 200. After
        # provider_septic_shock_info windows the count over (ORGNPINM,
        # THRU_DT_YEAR), every from-row should see providerSepticShockAnnualVolume == 2.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                        icd_dgns_cd1="R6521"),
                _ip_base_row_with_codes(2, 12, 20200210, 20200215,
                                        icd_dgns_cd1="R6521"),
                _ip_base_row_with_codes(3, 13, 20200310, 20200315,
                                        icd_dgns_cd1="I10"),
            ],
            rev_rows=[
                _ip_rev_row(1, 11, 20200115),
                _ip_rev_row(2, 12, 20200215),
                _ip_rev_row(3, 13, 20200315),
            ],
        )
        to_df = self._to(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 21, 20200115, 20200120),
                _ip_base_row_with_codes(2, 22, 20200215, 20200220),
                _ip_base_row_with_codes(3, 23, 20200315, 20200320),
            ],
            rev_rows=[
                _ip_rev_row(1, 21, 20200120),
                _ip_rev_row(2, 22, 20200220),
                _ip_rev_row(3, 23, 20200320),
            ],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 3
        for r in result:
            assert r["fromproviderSepticShockAnnualVolume"] == 2
        septic_claims = {r["fromCLAIMNO"] for r in result if r["fromsepticShock"] == 1}
        assert septic_claims == {11, 12}

    def test_septic_shock_propagates_across_multi_claim_stay(self, spark):
        # Multi-claim stay at hospital 100 (same DSYSRTKY=1, PROVIDER='P1',
        # ORGNPINM=100, ADMSN_DT=20200110):
        #   Interim claim (CLAIMNO=50, THRU_DT=20200112) has ICD_DGNS_CD1='R6521' -> septicShock=1
        #   Final claim   (CLAIMNO=9999, THRU_DT=20200120) has ICD_DGNS_CD1='I10' -> septicShock=0
        # get_unique_stays picks the latest THRU_DT_DAY row (CLAIMNO=9999),
        # but propagate_stay_info maxes septicShock across the stay BEFORE
        # the dedup -- so the surviving row carries the flag from its
        # interim sibling.
        # Without propagate_stay_info, fromsepticShock would be 0 and
        # fromproviderSepticShockAnnualVolume would be 0.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 50, 20200110, 20200112,
                                        icd_dgns_cd1="R6521"),    # interim, septic shock
                _ip_base_row_with_codes(1, 9999, 20200110, 20200120,
                                        icd_dgns_cd1="I10"),       # final, no septic shock
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112),
                _ip_rev_row(1, 9999, 20200120),
            ],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        # Final row survived the dedup (max THRU_DT_DAY).
        assert r["fromCLAIMNO"] == 9999
        # propagate_stay_info maxed septicShock onto the surviving row.
        assert r["fromsepticShock"] == 1
        # And the septic-shock annual-volume window sum (= 1 surviving stay
        # with septicShock=1) reflects the propagation.
        assert r["fromproviderSepticShockAnnualVolume"] == 1


# ============================================================
# Ischemic-stroke chunk: dates + add_ishStroke(inpatient=True)
# + add_anyStroke -> get_stays -> add_providerAnnualVolume(col="anyStroke") -> get_transfers
# ============================================================

def _run_ish_stroke_stays_for_provider(spark, *, orgnpinm, sysid, fips, state_fips,
                                       base_rows, rev_rows):
    from cms.base import add_ishStroke, add_anyStroke
    from cms.stays import get_stays, add_providerAnnualVolume

    baseDF, summary = _setup_base_and_revenue(
        spark, orgnpinm=orgnpinm, base_rows=base_rows, rev_rows=rev_rows)
    # add_ishStroke(inpatient=True) reads PRNCPAL_DGNS_CD and DRG_CD; adds
    # ishStrokeDgns + ishStrokeDrg + ishStroke (3 withColumns).
    baseDF = add_ishStroke(baseDF, inpatient=True)
    # add_anyStroke ORs whichever stroke flags are already present; with only
    # ishStroke set, anyStroke == ishStroke.
    baseDF = add_anyStroke(baseDF)
    baseDF = baseDF.localCheckpoint(eager=True)

    staysDF = get_stays(baseDF, summary, claimType="ip")
    staysDF = add_providerAnnualVolume(staysDF, col="anyStroke")
    return _tag_provider_attrs(staysDF, sysid, fips, state_fips)


class TestIshStrokePipeline:
    """End-to-end: PRNCPAL_DGNS_CD='I63...' OR DRG_CD in {61,62,63} flows
    through add_ishStroke -> add_anyStroke -> propagate_stay_info ->
    add_providerAnnualVolume(col="anyStroke") -> get_transfers. Both detection paths
    (diagnosis-driven and DRG-driven) are exercised."""

    FROM_NPI = 100
    TO_NPI = 200

    def _from(self, spark, base_rows, rev_rows):
        return _run_ish_stroke_stays_for_provider(
            spark, orgnpinm=self.FROM_NPI, sysid=7,
            fips="01001", state_fips="01",
            base_rows=base_rows, rev_rows=rev_rows)

    def _to(self, spark, base_rows, rev_rows):
        return _run_ish_stroke_stays_for_provider(
            spark, orgnpinm=self.TO_NPI, sysid=8,
            fips="01003", state_fips="02",
            base_rows=base_rows, rev_rows=rev_rows)

    def test_ish_stroke_via_principal_diagnosis(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               prncpal_dgns_cd="I63")],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromishStrokeDgns"] == 1
        assert r["fromishStroke"] == 1
        assert r["fromanyStroke"] == 1
        assert r["fromproviderAnyStrokeAnnualVolume"] == 1
        assert r["toishStroke"] == 0
        assert r["toproviderAnyStrokeAnnualVolume"] == 0

    def test_ish_stroke_via_drg_code(self, spark):
        # DRG_CD 61 sets ishStrokeDrg=1 even with no PRNCPAL_DGNS_CD;
        # add_ishStroke(inpatient=True) ORs the two predicates.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               drg_cd=61)],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromishStrokeDgns"] == 0
        assert r["fromishStrokeDrg"] == 1
        assert r["fromishStroke"] == 1
        assert r["fromanyStroke"] == 1
        assert r["fromproviderAnyStrokeAnnualVolume"] == 1

    def test_ish_stroke_propagates_across_multi_claim_stay(self, spark):
        # Multi-claim stay at hospital 100 (same DSYSRTKY=1, ADMSN_DT=20200110):
        #   Interim (CLAIMNO=50, THRU_DT=20200112): PRNCPAL_DGNS_CD='I63'  -> ishStroke=1, anyStroke=1
        #   Final   (CLAIMNO=9999, THRU_DT=20200120): no stroke code        -> ishStroke=0, anyStroke=0
        # propagate_stay_info now uses schema-diff (any enricher-added
        # numeric column that's not in the raw ipBase schema), so
        # ishStrokeDgns / ishStroke / anyStroke ALL get maxed onto the
        # surviving final row -- not just the columns from the old
        # hardcoded allowlist. providerAnyStrokeAnnualVolume's window sum reflects
        # the propagated anyStroke.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 50, 20200110, 20200112,
                                        prncpal_dgns_cd="I63"),
                _ip_base_row_with_codes(1, 9999, 20200110, 20200120),
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112),
                _ip_rev_row(1, 9999, 20200120),
            ],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromCLAIMNO"] == 9999  # final row survived the dedup
        # propagate_stay_info maxed each of these onto the surviving row.
        assert r["fromishStrokeDgns"] == 1
        assert r["fromishStroke"] == 1
        assert r["fromanyStroke"] == 1
        assert r["fromproviderAnyStrokeAnnualVolume"] == 1


# ============================================================
# tPA chunk: dates + add_dgnsCodeAll + add_prcdrCodeAll +
# add_tpa(inpatient=True) -> get_stays ->
# add_provider_stroke_treatment_info(inpatient=False) -> get_transfers
#
# inpatient=False on provider_stroke_treatment_info skips the
# evt mean/vol additions (those need an evt column we don't add
# in this chunk) and gives us only providerTpaMean / providerTpaVol.
# ============================================================

def _run_tpa_stays_for_provider(spark, *, orgnpinm, sysid, fips, state_fips,
                                base_rows, rev_rows):
    from cms.base import add_dgnsCodeAll, add_prcdrCodeAll, add_tpa
    from cms.stays import get_stays, add_provider_stroke_treatment_info

    baseDF, summary = _setup_base_and_revenue(
        spark, orgnpinm=orgnpinm, base_rows=base_rows, rev_rows=rev_rows)
    baseDF = add_dgnsCodeAll(baseDF)
    baseDF = add_prcdrCodeAll(baseDF)
    # add_tpa(inpatient=True) internally adds tpaPrcdr, tpaDgns, tpaDrg, tpa.
    baseDF = add_tpa(baseDF, inpatient=True)
    # The 25-element array cols (dgnsCodeAll, prcdrCodeAll) + their filter/
    # arrays_overlap expressions through propagate_stay_info + get_transfers
    # saturate catalyst even at large heap. Parquet round-trip cleanly cuts
    # lineage; localCheckpoint alone is not enough.
    import tempfile, os as _os
    tmpdir = tempfile.mkdtemp(prefix="tpa_base_")
    parquet_path = _os.path.join(tmpdir, "base.parquet")
    baseDF.drop("dgnsCodeAll", "prcdrCodeAll").write.mode("overwrite").parquet(parquet_path)
    baseDF = spark.read.parquet(parquet_path)

    staysDF = get_stays(baseDF, summary, claimType="ip")
    staysDF = add_provider_stroke_treatment_info(staysDF, inpatient=False)
    return _tag_provider_attrs(staysDF, sysid, fips, state_fips)


class TestTpaPipeline:
    """End-to-end: the three detection paths into add_tpa flow through to
    fromtpa and fromproviderTpaVol on the transfer:
      - ICD_PRCDR_CD = '3E03317'           (tpaPrcdr)
      - ICD_DGNS_CD = 'Z9282'              (tpaDgns)
      - DRG_CD in {61, 62, 63}             (tpaDrg)"""

    FROM_NPI = 100
    TO_NPI = 200

    def _from(self, spark, base_rows, rev_rows):
        return _run_tpa_stays_for_provider(
            spark, orgnpinm=self.FROM_NPI, sysid=7,
            fips="01001", state_fips="01",
            base_rows=base_rows, rev_rows=rev_rows)

    def _to(self, spark, base_rows, rev_rows):
        return _run_tpa_stays_for_provider(
            spark, orgnpinm=self.TO_NPI, sysid=8,
            fips="01003", state_fips="02",
            base_rows=base_rows, rev_rows=rev_rows)

    def test_tpa_via_procedure_code(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               icd_prcdr_cd1="3E03317")],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromtpaPrcdr"] == 1
        assert r["fromtpa"] == 1
        assert r["fromproviderTpaVol"] == 1
        assert r["totpa"] == 0
        assert r["toproviderTpaVol"] == 0

    def test_tpa_via_drg_code(self, spark):
        # DRG 62 alone triggers tpaDrg=1 (and thus tpa=1) per add_tpaDrg's
        # tpaDrgCodes=[61,62,63] branch.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               drg_cd=62)],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromtpaPrcdr"] == 0
        assert r["fromtpaDrg"] == 1
        assert r["fromtpa"] == 1
        assert r["fromproviderTpaVol"] == 1

    def test_tpa_propagates_across_multi_claim_stay(self, spark):
        # Multi-claim stay at hospital 100 (same DSYSRTKY=1, ADMSN_DT=20200110):
        #   Interim (CLAIMNO=50, THRU_DT=20200112): ICD_PRCDR_CD1='3E03317' -> tpa=1
        #   Final   (CLAIMNO=9999, THRU_DT=20200120): no tpa codes           -> tpa=0
        # propagate_stay_info maxes tpa across the stay before dedup; the
        # surviving final row inherits the flag. providerTpaVol = sum(tpa)
        # over (ORGNPINM, year) = 1 because the surviving stay has tpa=1.
        # Without propagate, fromtpa=0 and fromproviderTpaVol=0.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 50, 20200110, 20200112,
                                        icd_prcdr_cd1="3E03317"),
                _ip_base_row_with_codes(1, 9999, 20200110, 20200120),
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112),
                _ip_rev_row(1, 9999, 20200120),
            ],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromCLAIMNO"] == 9999  # final row survived the dedup
        # propagate_stay_info maxed tpa onto the surviving row.
        assert r["fromtpaPrcdr"] == 1
        assert r["fromtpa"] == 1
        assert r["fromproviderTpaVol"] == 1


# ============================================================
# EVT chunk: dates + add_prcdrCodeAll + add_ishStrokeDgns +
# add_evt -> get_stays -> get_transfers
#
# add_evt -> add_evtDrg -> add_ccvPrcdr (needs prcdrCodeAll)
# AND add_evtDrg also reads ishStrokeDgns, which add_evt does NOT
# build itself -- so the helper calls add_ishStrokeDgns first.
# Providers don't get a dedicated add_providerEvtVol in stays.py;
# add_provider_stroke_treatment_info bundles evt with tpa. To
# keep this chunk independent of tpa we compute providerEvtVol
# inline with a window sum (the same shape stays.py uses).
# ============================================================

def _run_evt_stays_for_provider(spark, *, orgnpinm, sysid, fips, state_fips,
                                base_rows, rev_rows):
    from pyspark.sql.window import Window
    from cms.base import add_prcdrCodeAll, add_ishStrokeDgns, add_evt
    from cms.stays import get_stays

    baseDF, summary = _setup_base_and_revenue(
        spark, orgnpinm=orgnpinm, base_rows=base_rows, rev_rows=rev_rows)
    baseDF = add_prcdrCodeAll(baseDF)
    baseDF = add_ishStrokeDgns(baseDF)
    # add_evt internally adds ccvPrcdr, evtDrg, evtPrcdr, evt.
    baseDF = add_evt(baseDF)
    # prcdrCodeAll's 25-element-array + arrays_overlap expressions through
    # propagate_stay_info + get_transfers saturate catalyst. Parquet
    # round-trip cleanly cuts lineage; localCheckpoint alone is not enough.
    import tempfile, os as _os
    tmpdir = tempfile.mkdtemp(prefix="evt_base_")
    parquet_path = _os.path.join(tmpdir, "base.parquet")
    baseDF.drop("prcdrCodeAll").write.mode("overwrite").parquet(parquet_path)
    baseDF = spark.read.parquet(parquet_path)

    staysDF = get_stays(baseDF, summary, claimType="ip")
    # No add_providerEvtVol exists in stays.py independently of tpa, so add
    # the window sum directly -- same partition shape as add_provider_*Vol.
    eachProvider = Window.partitionBy(["ORGNPINM", "THRU_DT_YEAR"])
    staysDF = staysDF.withColumn(
        "providerEvtVol", F.sum(F.col("evt")).over(eachProvider))
    return _tag_provider_attrs(staysDF, sysid, fips, state_fips)


class TestEvtPipeline:
    """End-to-end: the two detection paths into add_evt flow through to
    fromevt and fromproviderEvtVol on the transfer:
      - ICD_PRCDR_CD in the EVT thrombectomy code set ('03CG3ZZ' etc.) -> evtPrcdr
      - DRG_CD in {23,24} with PRNCPAL_DGNS_CD ~ I63 and no ccvPrcdr -> evtDrg"""

    FROM_NPI = 100
    TO_NPI = 200

    def _from(self, spark, base_rows, rev_rows):
        return _run_evt_stays_for_provider(
            spark, orgnpinm=self.FROM_NPI, sysid=7,
            fips="01001", state_fips="01",
            base_rows=base_rows, rev_rows=rev_rows)

    def _to(self, spark, base_rows, rev_rows):
        return _run_evt_stays_for_provider(
            spark, orgnpinm=self.TO_NPI, sysid=8,
            fips="01003", state_fips="02",
            base_rows=base_rows, rev_rows=rev_rows)

    def test_evt_via_procedure_code(self, spark):
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               icd_prcdr_cd1="03CG3ZZ")],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromevtPrcdr"] == 1
        assert r["fromevt"] == 1
        assert r["fromproviderEvtVol"] == 1
        assert r["toevt"] == 0
        assert r["toproviderEvtVol"] == 0

    def test_evt_via_drg_with_ischemic_stroke(self, spark):
        # DRG 23 + ishStrokeDgns=1 (PRNCPAL_DGNS_CD='I63') + no ccvPrcdr -> evtDrg=1.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 11, 20200110, 20200115,
                                               prncpal_dgns_cd="I63",
                                               drg_cd=23)],
            rev_rows=[_ip_rev_row(1, 11, 20200115)],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200115, 20200120)],
            rev_rows=[_ip_rev_row(1, 21, 20200120)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromevtDrg"] == 1
        assert r["fromevtPrcdr"] == 0
        assert r["fromevt"] == 1
        assert r["fromproviderEvtVol"] == 1

    def test_evt_propagates_across_multi_claim_stay(self, spark):
        # Multi-claim stay at hospital 100 (same DSYSRTKY=1, ADMSN_DT=20200110):
        #   Interim (CLAIMNO=50, THRU_DT=20200112): ICD_PRCDR_CD1='03CG3ZZ' -> evt=1
        #   Final   (CLAIMNO=9999, THRU_DT=20200120): no evt codes           -> evt=0
        # propagate_stay_info maxes evt (and evtPrcdr) across the stay
        # before dedup; the surviving final row inherits the flag.
        # providerEvtVol = sum(evt) over (ORGNPINM, year) = 1.
        # Without propagate, fromevt=0 and fromproviderEvtVol=0.
        from cms.transfers import get_transfers
        from_df = self._from(
            spark,
            base_rows=[
                _ip_base_row_with_codes(1, 50, 20200110, 20200112,
                                        icd_prcdr_cd1="03CG3ZZ"),
                _ip_base_row_with_codes(1, 9999, 20200110, 20200120),
            ],
            rev_rows=[
                _ip_rev_row(1, 50, 20200112),
                _ip_rev_row(1, 9999, 20200120),
            ],
        )
        to_df = self._to(
            spark,
            base_rows=[_ip_base_row_with_codes(1, 21, 20200121, 20200125)],
            rev_rows=[_ip_rev_row(1, 21, 20200125)],
        )
        result = get_transfers(fromStaysDf=from_df, toStaysDf=to_df, transferType=TransferType.inpatientToInpatient).collect()
        assert len(result) == 1
        r = result[0]
        assert r["fromCLAIMNO"] == 9999  # final row survived the dedup
        # propagate_stay_info maxed evt onto the surviving row.
        assert r["fromevtPrcdr"] == 1
        assert r["fromevt"] == 1
        assert r["fromproviderEvtVol"] == 1


# ============================================================
# Tests for get_edgeList / get_nodeListWithAddress — the graph
# edge list and node list extracted from a final transfers DF.
# These operate on a transfers-shaped DF that already carries the
# from*/to* node and provider-address columns (the post-pipeline
# grain). Extra columns (year, claim no) are included to verify
# they are ignored and do not affect distinctness.
# ============================================================

def _nodes_edges_schema():
    return StructType([
        StructField("fromORGNPINM", IntegerType(), True),
        StructField("toORGNPINM", IntegerType(), True),
        StructField("fromproviderAddress", StringType(), True),
        StructField("toproviderAddress", StringType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("fromCLAIMNO", StringType(), True),
    ])


def make_nodes_edges_df(spark, rows):
    """rows: list of
    (fromNPI, toNPI, fromAddress, toAddress, fromYear, fromClaim) tuples."""
    data = [
        {"fromORGNPINM": f, "toORGNPINM": t,
         "fromproviderAddress": fa, "toproviderAddress": ta,
         "fromTHRU_DT_YEAR": fy, "fromCLAIMNO": fc}
        for f, t, fa, ta, fy, fc in rows
    ]
    return spark.createDataFrame(data, schema=_nodes_edges_schema())


class TestGetEdgeList:

    def test_only_from_to_columns_returned(self, spark):
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [(100, 200, "addrA", "addrB", 2020, "a1")])
        result = get_edgeList(df)
        assert result.columns == ["fromORGNPINM", "toORGNPINM"]

    def test_single_edge(self, spark):
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [(100, 200, "addrA", "addrB", 2020, "a1")])
        edges = {(r["fromORGNPINM"], r["toORGNPINM"]) for r in get_edgeList(df).collect()}
        assert edges == {(100, 200)}

    def test_duplicate_transfers_collapse_to_one_edge(self, spark):
        # Three A->B transfers (distinct claims) -> a single edge.
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 200, "addrA", "addrB", 2020, "a2"),
            (100, 200, "addrA", "addrB", 2020, "a3"),
        ])
        result = get_edgeList(df).collect()
        assert len(result) == 1
        assert (result[0]["fromORGNPINM"], result[0]["toORGNPINM"]) == (100, 200)

    def test_direction_aware(self, spark):
        # A->B and B->A are distinct directed edges, both retained.
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (200, 100, "addrB", "addrA", 2020, "b1"),
        ])
        edges = {(r["fromORGNPINM"], r["toORGNPINM"]) for r in get_edgeList(df).collect()}
        assert edges == {(100, 200), (200, 100)}

    def test_edge_list_is_year_less(self, spark):
        # Same pair across two years collapses to ONE edge -- unlike the dyad
        # column (which encodes the year), the edge list is structural only.
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 200, "addrA", "addrB", 2021, "a2"),
        ])
        result = get_edgeList(df).collect()
        assert len(result) == 1
        assert (result[0]["fromORGNPINM"], result[0]["toORGNPINM"]) == (100, 200)

    def test_multiple_distinct_edges(self, spark):
        from cms.transfers import get_edgeList
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 300, "addrA", "addrC", 2020, "a2"),
            (300, 200, "addrC", "addrB", 2020, "c1"),
            (300, 200, "addrC", "addrB", 2020, "c2"),  # duplicate of the edge above
        ])
        edges = {(r["fromORGNPINM"], r["toORGNPINM"]) for r in get_edgeList(df).collect()}
        assert edges == {(100, 200), (100, 300), (300, 200)}


class TestGetNodeListWithAddress:

    def test_columns_renamed_to_canonical(self, spark):
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [(100, 200, "addrA", "addrB", 2020, "a1")])
        result = get_nodeListWithAddress(df)
        assert result.columns == ["ORGNPINM", "providerAddress"]

    def test_pools_from_and_to_sides(self, spark):
        # A single A->B transfer yields two nodes: A (from side) and B (to side).
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [(100, 200, "addrA", "addrB", 2020, "a1")])
        nodes = {(r["ORGNPINM"], r["providerAddress"]) for r in get_nodeListWithAddress(df).collect()}
        assert nodes == {(100, "addrA"), (200, "addrB")}

    def test_to_only_provider_represented(self, spark):
        # C never appears on the from side, only as a destination -> still a node.
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 300, "addrA", "addrC", 2020, "a2"),
        ])
        nodes = {(r["ORGNPINM"], r["providerAddress"]) for r in get_nodeListWithAddress(df).collect()}
        assert nodes == {(100, "addrA"), (200, "addrB"), (300, "addrC")}

    def test_provider_on_both_sides_deduped(self, spark):
        # B appears as a destination (A->B) and as a source (B->C) with the same
        # address -> a single node row, not two.
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (200, 300, "addrB", "addrC", 2020, "b1"),
        ])
        nodes = [(r["ORGNPINM"], r["providerAddress"]) for r in get_nodeListWithAddress(df).collect()]
        assert sorted(nodes) == [(100, "addrA"), (200, "addrB"), (300, "addrC")]
        # B appears exactly once despite being on both sides.
        assert nodes.count((200, "addrB")) == 1

    def test_repeated_transfers_collapse_to_one_node_each(self, spark):
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 200, "addrA", "addrB", 2020, "a2"),
            (100, 200, "addrA", "addrB", 2021, "a3"),
        ])
        nodes = {(r["ORGNPINM"], r["providerAddress"]) for r in get_nodeListWithAddress(df).collect()}
        assert nodes == {(100, "addrA"), (200, "addrB")}

    def test_same_npi_different_address_kept_separate(self, spark):
        # The node identity is the (NPI, address) pair, so a provider reported at
        # two addresses yields two rows.
        from cms.transfers import get_nodeListWithAddress
        df = make_nodes_edges_df(spark, [
            (100, 200, "addrA", "addrB", 2020, "a1"),
            (100, 300, "addrA2", "addrC", 2021, "a2"),
        ])
        nodes = {(r["ORGNPINM"], r["providerAddress"]) for r in get_nodeListWithAddress(df).collect()}
        assert (100, "addrA") in nodes
        assert (100, "addrA2") in nodes


# ============================================================
# Tests for add_providerAnnualStays_info -- counts staysDF per provider-year and joins
# the sender's discharges and admissions and the receiver's admissions, all matched to
# fromTHRU_DT_YEAR, with a 0-fill for provider-years without stays.
# ============================================================

_STAYS_INFO_COLS = ["fromproviderAnnualDischarges", "fromproviderAnnualAdmissions", "toproviderAnnualAdmissions"]


def _transfers_keys_schema():
    return StructType([
        StructField("rowId",            StringType(),  True),
        StructField("fromORGNPINM",     IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("toORGNPINM",       IntegerType(), True),
        StructField("toTHRU_DT_YEAR",   IntegerType(), True),
    ])


def make_transfers_keys_df(spark, rows):
    """rows: list of (rowId, fromORGNPINM, fromTHRU_DT_YEAR, toORGNPINM, toTHRU_DT_YEAR)."""
    cols = ["rowId", "fromORGNPINM", "fromTHRU_DT_YEAR", "toORGNPINM", "toTHRU_DT_YEAR"]
    data = [dict(zip(cols, r)) for r in rows]
    return spark.createDataFrame(data, schema=_transfers_keys_schema())


def _stays_years_schema():
    return StructType([
        StructField("ORGNPINM",      IntegerType(), True),
        StructField("ADMSN_DT_YEAR", IntegerType(), True),
        StructField("THRU_DT_YEAR",  IntegerType(), True),
    ])


def make_stays_years_df(spark, rows):
    """rows: list of (ORGNPINM, ADMSN_DT_YEAR, THRU_DT_YEAR), one row per stay."""
    cols = ["ORGNPINM", "ADMSN_DT_YEAR", "THRU_DT_YEAR"]
    data = [dict(zip(cols, r)) for r in rows]
    return spark.createDataFrame(data, schema=_stays_years_schema())


def _same_year_stays(provider, year, n):
    return [(provider, year, year)] * n


def _stays_info(spark, transferRows, stayRows):
    from cms.transfers import add_providerAnnualStays_info
    out = add_providerAnnualStays_info(make_transfers_keys_df(spark, transferRows), make_stays_years_df(spark, stayRows))
    return {r["rowId"]: r for r in out.collect()}


class TestAddProviderAnnualStaysInfo:

    def test_columns_added(self, spark):
        from cms.transfers import add_providerAnnualStays_info
        transfers = make_transfers_keys_df(spark, [("t1", 100, 2020, 200, 2020)])
        stays = make_stays_years_df(spark, _same_year_stays(100, 2020, 1) + _same_year_stays(200, 2020, 1))
        out = add_providerAnnualStays_info(transfers, stays)
        for c in _STAYS_INFO_COLS:
            assert c in out.columns

    def test_stays_counted(self, spark):
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)],
                        _same_year_stays(100, 2020, 5) + _same_year_stays(200, 2020, 9))["t1"]
        assert r["fromproviderAnnualDischarges"] == 5
        assert r["fromproviderAnnualAdmissions"] == 5
        assert r["toproviderAnnualAdmissions"] == 9

    def test_to_side_counts_by_admission_year(self, spark):
        # Receiving stay admitted 2020, discharged 2021: it counts in the 2020 transfer year.
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2021)],
                        [(200, 2020, 2021), (200, 2020, 2020), (200, 2021, 2021)])["t1"]
        assert r["toproviderAnnualAdmissions"] == 2

    def test_from_side_discharges_by_discharge_year(self, spark):
        # Sending-hospital stay admitted 2019, discharged 2020 counts; the one discharged 2021 does not.
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)],
                        [(100, 2019, 2020), (100, 2020, 2020), (100, 2020, 2021)])["t1"]
        assert r["fromproviderAnnualDischarges"] == 2

    def test_from_side_admissions_by_admission_year(self, spark):
        # Sending-hospital stay admitted 2020, discharged 2021 counts; the one admitted 2019 does not.
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)],
                        [(100, 2020, 2021), (100, 2020, 2020), (100, 2019, 2020)])["t1"]
        assert r["fromproviderAnnualAdmissions"] == 2

    def test_union_one_value_per_provider_year(self, spark):
        # ED and IP rows of the same sender-year get the same counts, whatever their transferType.
        from cms.transfers import add_providerAnnualStays_info
        transfers = (make_transfers_keys_df(spark, [("ed", 100, 2020, 200, 2020)]).withColumn("transferType", F.lit(1))
                     .unionByName(make_transfers_keys_df(spark, [("ip", 100, 2020, 200, 2020)]).withColumn("transferType", F.lit(2))))
        stays = make_stays_years_df(spark, [(100, 2020, 2021), (100, 2020, 2020), (100, 2019, 2020), (100, 2019, 2020)])
        by_row = {r["rowId"]: r for r in add_providerAnnualStays_info(transfers, stays).collect()}
        assert len(by_row) == 2
        for rowId in ("ed", "ip"):
            assert by_row[rowId]["fromproviderAnnualDischarges"] == 3
            assert by_row[rowId]["fromproviderAnnualAdmissions"] == 2

    def test_missing_from_filled_zero(self, spark):
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)], _same_year_stays(200, 2020, 9))["t1"]
        assert r["fromproviderAnnualDischarges"] == 0
        assert r["fromproviderAnnualAdmissions"] == 0
        assert r["toproviderAnnualAdmissions"] == 9

    def test_missing_to_filled_zero(self, spark):
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)], _same_year_stays(100, 2020, 5))["t1"]
        assert r["fromproviderAnnualDischarges"] == 5
        assert r["fromproviderAnnualAdmissions"] == 5
        assert r["toproviderAnnualAdmissions"] == 0

    def test_both_missing_filled_zero(self, spark):
        r = _stays_info(spark, [("t1", 100, 2020, 200, 2020)], _same_year_stays(300, 2020, 3))["t1"]
        for c in _STAYS_INFO_COLS:
            assert r[c] == 0

    def test_no_transfer_rows_dropped(self, spark):
        # left_outer: every transfer row survives even with an empty staysDF.
        by_row = _stays_info(spark, [
            ("t1", 100, 2020, 200, 2020),
            ("t2", 101, 2020, 201, 2020),
            ("t3", 102, 2021, 202, 2021),
        ], [])
        assert set(by_row) == {"t1", "t2", "t3"}
        for r in by_row.values():
            for c in _STAYS_INFO_COLS:
                assert r[c] == 0

    def test_many_stays_do_not_duplicate_transfers(self, spark):
        from cms.transfers import add_providerAnnualStays_info
        transfers = make_transfers_keys_df(spark, [
            ("t1", 100, 2020, 200, 2020),
            ("t2", 100, 2020, 200, 2020),
        ])
        stays = make_stays_years_df(spark, _same_year_stays(100, 2020, 4) + _same_year_stays(200, 2020, 6))
        assert add_providerAnnualStays_info(transfers, stays).count() == 2

    def test_partition_independent_per_provider_year(self, spark):
        by_row = _stays_info(spark, [
            ("t1", 100, 2020, 200, 2020),
            ("t2", 100, 2021, 200, 2021),
        ], _same_year_stays(100, 2020, 5) + _same_year_stays(100, 2021, 7)
           + _same_year_stays(200, 2020, 9) + _same_year_stays(200, 2021, 2))
        assert by_row["t1"]["fromproviderAnnualDischarges"] == 5 and by_row["t1"]["toproviderAnnualAdmissions"] == 9
        assert by_row["t2"]["fromproviderAnnualDischarges"] == 7 and by_row["t2"]["toproviderAnnualAdmissions"] == 2

    @pytest.mark.parametrize("col", _STAYS_INFO_COLS)
    def test_existing_column_raises(self, spark, col):
        # e.g. staysF.add_providerAnnual{Discharges,Admissions} run on the stays before get_transfers
        from cms.transfers import add_providerAnnualStays_info
        transfers = make_transfers_keys_df(spark, [("t1", 100, 2020, 200, 2020)]).withColumn(col, F.lit(1))
        stays = make_stays_years_df(spark, _same_year_stays(100, 2020, 1))
        with pytest.raises(ValueError, match=col):
            add_providerAnnualStays_info(transfers, stays)


# ============================================================
# Tests for add_nodeProportionTransferredOut -- per transfer type: IP->IP divides by
# the sender's discharges (the transferred-out stays are among them), ED->IP by its
# admissions + transfers out (ED patients sent out were never admitted there).
# ============================================================

_OUT_ED = 1  # TransferType.edToInpatient
_OUT_IP = 2  # TransferType.inpatientToInpatient


def _prop_out_schema():
    return StructType([
        StructField("rowId",                        StringType(),  True),
        StructField("transferType",                 IntegerType(), True),
        StructField("nodeOutVol",                   IntegerType(), True),
        StructField("fromproviderAnnualDischarges", IntegerType(), True),
        StructField("fromproviderAnnualAdmissions", IntegerType(), True),
    ])


def make_prop_out_df(spark, rows):
    """rows: list of (rowId, transferType, nodeOutVol, stays) -- stays used for both
    fromproviderAnnualDischarges and fromproviderAnnualAdmissions -- or
    (rowId, transferType, nodeOutVol, fromproviderAnnualDischarges, fromproviderAnnualAdmissions)."""
    cols = ["rowId", "transferType", "nodeOutVol", "fromproviderAnnualDischarges", "fromproviderAnnualAdmissions"]
    rows = [r if len(r) == 5 else (*r, r[3]) for r in rows]
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=_prop_out_schema())


def _prop_out(spark, rows):
    from cms.transfers import add_nodeProportionTransferredOut
    return {r["rowId"]: r["nodeProportionTransferredOut"]
            for r in add_nodeProportionTransferredOut(make_prop_out_df(spark, rows)).collect()}


class TestAddNodeProportionTransferredOut:

    def test_column_added(self, spark):
        from cms.transfers import add_nodeProportionTransferredOut
        out = add_nodeProportionTransferredOut(make_prop_out_df(spark, [("r", _OUT_ED, 3, 7)]))
        assert "nodeProportionTransferredOut" in out.columns

    def test_ed_basic_ratio(self, spark):
        # 3 transferred out of 3 + 7 admitted = 10 -> 0.3
        assert _prop_out(spark, [("r", _OUT_ED, 3, 7)])["r"] == pytest.approx(0.3)

    def test_ed_transferred_everyone_is_one(self, spark):
        # Admitted no one (annualStays 0-filled) -> every patient transferred out -> 1.0
        assert _prop_out(spark, [("r", _OUT_ED, 5, 0)])["r"] == pytest.approx(1.0)

    def test_ed_never_zero_lower_bound(self, spark):
        # A transfer row always has nodeOutVol >= 1, so the proportion is strictly > 0.
        v = _prop_out(spark, [("r", _OUT_ED, 1, 999)])["r"]
        assert 0.0 < v == pytest.approx(1 / 1000)

    def test_ed_multiple_rows_in_unit_interval(self, spark):
        by = _prop_out(spark, [("a", _OUT_ED, 3, 7), ("b", _OUT_ED, 5, 0), ("c", _OUT_ED, 2, 2)])
        assert by["a"] == pytest.approx(0.3)
        assert by["b"] == pytest.approx(1.0)
        assert by["c"] == pytest.approx(0.5)
        for v in by.values():
            assert 0.0 < v <= 1.0

    def test_ip_stays_already_include_transfers(self, spark):
        # 10 of the sender's 100 stays transferred out -> 10 / 100, not 10 / 110
        assert _prop_out(spark, [("r", _OUT_IP, 10, 100)])["r"] == pytest.approx(0.10)

    def test_ip_transferred_everyone_is_one(self, spark):
        assert _prop_out(spark, [("r", _OUT_IP, 5, 5)])["r"] == pytest.approx(1.0)

    def test_ip_zero_stays_is_null(self, spark):
        # staysDF lacks the sender-year -> 0-filled -> null, not a division by zero
        assert _prop_out(spark, [("r", _OUT_IP, 5, 0)])["r"] is None

    def test_ip_one_stay_is_its_ratio(self, spark):
        # only a denominator of 0 is null
        assert _prop_out(spark, [("r", _OUT_IP, 1, 1)])["r"] == pytest.approx(1.0)

    def test_union_rows_use_their_own_formula(self, spark):
        # Same sender-year in both sets: each row divides by its own type's denominator.
        by = _prop_out(spark, [("ed", _OUT_ED, 10, 100), ("ip", _OUT_IP, 10, 100)])
        assert by["ed"] == pytest.approx(10 / 110)
        assert by["ip"] == pytest.approx(10 / 100)

    def test_ed_uses_admissions_ip_uses_discharges(self, spark):
        # sender-year with 100 discharges and 90 admissions
        by = _prop_out(spark, [("ed", _OUT_ED, 10, 100, 90), ("ip", _OUT_IP, 10, 100, 90)])
        assert by["ed"] == pytest.approx(10 / (90 + 10))
        assert by["ip"] == pytest.approx(10 / 100)

    def test_other_type_is_null(self, spark):
        assert _prop_out(spark, [("r", 99, 3, 7)])["r"] is None


# ============================================================
# Tests for add_nodeFromLosMean.
# ============================================================

def make_node_los_df(spark, rows):
    """rows: list of (fromCLAIMNO, fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, transferType, fromlos)."""
    return spark.createDataFrame(rows, "fromCLAIMNO string, fromORGNPINM int, toORGNPINM int, fromTHRU_DT_YEAR int, "
                                       "transferType int, fromlos int")


def _los_mean(spark, rows):
    from cms.transfers import add_nodeFromLosMean
    return {r["fromCLAIMNO"]: r["nodeFromLosMean"] for r in add_nodeFromLosMean(make_node_los_df(spark, rows)).collect()}


_IP_TYPE = int(TransferType.inpatientToInpatient)
_ED_TYPE = int(TransferType.edToInpatient)


class TestAddNodeFromLosMean:

    def test_mean_per_sender_year(self, spark):
        # sender 100 in 2020: los 2, 4, 9 to different receivers -> 5; its 2021 transfer and sender 101 are other groups
        out = _los_mean(spark, [("a", 100, 200, 2020, _IP_TYPE, 2), ("b", 100, 300, 2020, _IP_TYPE, 4),
                                ("c", 100, 400, 2020, _IP_TYPE, 9), ("d", 100, 200, 2021, _IP_TYPE, 1),
                                ("e", 101, 200, 2020, _IP_TYPE, 7)])
        assert out["a"] == out["b"] == out["c"] == pytest.approx(5.0)
        assert out["d"] == pytest.approx(1.0)
        assert out["e"] == pytest.approx(7.0)

    def test_null_skipped_and_all_null_is_null(self, spark):
        out = _los_mean(spark, [("a", 100, 200, 2020, _IP_TYPE, 3), ("b", 100, 300, 2020, _IP_TYPE, None),
                                ("c", 101, 200, 2020, _IP_TYPE, None)])
        assert out["b"] == pytest.approx(3.0)
        assert out["c"] is None

    def test_union_keeps_ed_rows_out_of_the_inpatient_mean(self, spark):
        # sender 100 in 2020 on a union: two IP->IP transfers (los 2, 6) and two ED->IP ones, whose fromlos is null
        # after get_union -> IP rows 4, ED rows null
        out = _los_mean(spark, [("a", 100, 200, 2020, _IP_TYPE, 2), ("b", 100, 300, 2020, _IP_TYPE, 6),
                                ("c", 100, 200, 2020, _ED_TYPE, None), ("d", 100, 400, 2020, _ED_TYPE, None)])
        assert out["a"] == out["b"] == pytest.approx(4.0)
        assert out["c"] is None and out["d"] is None

    @pytest.mark.parametrize("dropped", ["fromlos", "transferType"])
    def test_missing_column_raises(self, spark, dropped):
        from cms.transfers import add_nodeFromLosMean
        df = make_node_los_df(spark, [("a", 100, 200, 2020, _ED_TYPE, None)]).drop(dropped)
        with pytest.raises(ValueError):
            add_nodeFromLosMean(df)


# ============================================================
# Tests for add_nodeToProportionFromEd.
# ============================================================

def _node_from_ed_schema():
    return StructType([
        StructField("toORGNPINM",       IntegerType(), True),
        StructField("fromTHRU_DT_YEAR", IntegerType(), True),
        StructField("transferType",     IntegerType(), True),
    ])


def make_node_from_ed_df(spark, rows):
    """rows: list of (toORGNPINM, fromTHRU_DT_YEAR, transferType)."""
    cols = ["toORGNPINM", "fromTHRU_DT_YEAR", "transferType"]
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=_node_from_ed_schema())


class TestAddNodeToProportionFromEd:

    def test_column_added(self, spark):
        from cms.transfers import add_nodeToProportionFromEd, TransferType
        df = make_node_from_ed_df(spark, [(200, 2020, int(TransferType.edToInpatient))])
        assert "nodeToProportionFromEd" in add_nodeToProportionFromEd(df).columns

    def test_basic_ratio(self, spark):
        # Receiver 200 in 2020: 3 ED + 1 inpatient -> 3/4 = 0.75.
        from cms.transfers import add_nodeToProportionFromEd, TransferType
        ed, ip = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)
        df = make_node_from_ed_df(spark, [(200, 2020, ed), (200, 2020, ed), (200, 2020, ed), (200, 2020, ip)])
        for r in add_nodeToProportionFromEd(df).collect():
            assert r["nodeToProportionFromEd"] == pytest.approx(0.75)

    def test_all_ed_is_one(self, spark):
        from cms.transfers import add_nodeToProportionFromEd, TransferType
        ed = int(TransferType.edToInpatient)
        df = make_node_from_ed_df(spark, [(200, 2020, ed), (200, 2020, ed)])
        assert add_nodeToProportionFromEd(df).collect()[0]["nodeToProportionFromEd"] == pytest.approx(1.0)

    def test_all_inpatient_is_zero(self, spark):
        from cms.transfers import add_nodeToProportionFromEd, TransferType
        ip = int(TransferType.inpatientToInpatient)
        df = make_node_from_ed_df(spark, [(200, 2020, ip), (200, 2020, ip)])
        assert add_nodeToProportionFromEd(df).collect()[0]["nodeToProportionFromEd"] == pytest.approx(0.0)

    def test_per_receiver_year(self, spark):
        # Each (toORGNPINM, fromTHRU_DT_YEAR) group computes independently.
        from cms.transfers import add_nodeToProportionFromEd, TransferType
        ed, ip = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)
        df = make_node_from_ed_df(spark, [
            (200, 2020, ed), (200, 2020, ip),   # 1/2
            (200, 2021, ed), (200, 2021, ed),   # 2/2
            (300, 2020, ip),                     # 0/1
        ])
        by = {(r["toORGNPINM"], r["fromTHRU_DT_YEAR"]): r["nodeToProportionFromEd"]
              for r in add_nodeToProportionFromEd(df).collect()}
        assert by[(200, 2020)] == pytest.approx(0.5)
        assert by[(200, 2021)] == pytest.approx(1.0)
        assert by[(300, 2020)] == pytest.approx(0.0)

    def test_denominator_excludes_other_types_and_nulls_when_empty(self, spark):
        # A receiver-year whose only transfers are neither ED nor inpatient (a hypothetical future
        # TransferType member) has denominator 0 -> null, rather than folding that type into the ratio.
        from cms.transfers import add_nodeToProportionFromEd
        other = 99  # not in {edToInpatient=1, inpatientToInpatient=2}
        df = make_node_from_ed_df(spark, [(200, 2020, other)])
        assert add_nodeToProportionFromEd(df).collect()[0]["nodeToProportionFromEd"] is None


# ============================================================
# Tests for add_nodeFromProportionFromEd.
# ============================================================

def make_node_sent_from_ed_df(spark, rows):
    """rows: list of (fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, transferType)."""
    cols = ["fromORGNPINM", "toORGNPINM", "fromTHRU_DT_YEAR", "transferType"]
    schema = StructType([StructField(c, IntegerType(), True) for c in cols])
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=schema)


class TestAddNodeFromProportionFromEd:

    def _by_sender_year(self, df):
        from cms.transfers import add_nodeFromProportionFromEd
        return {(r["fromORGNPINM"], r["fromTHRU_DT_YEAR"]): r["nodeFromProportionFromEd"]
                for r in add_nodeFromProportionFromEd(df).collect()}

    def test_column_added(self, spark):
        from cms.transfers import add_nodeFromProportionFromEd, TransferType
        df = make_node_sent_from_ed_df(spark, [(100, 200, 2020, int(TransferType.edToInpatient))])
        assert "nodeFromProportionFromEd" in add_nodeFromProportionFromEd(df).columns

    def test_basic_ratio_keys_on_sender(self, spark):
        # Sender 100 in 2020: 3 ED + 1 inpatient, to different receivers -> 3/4 = 0.75 on every row.
        from cms.transfers import TransferType
        ed, ip = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)
        df = make_node_sent_from_ed_df(spark, [(100, 200, 2020, ed), (100, 300, 2020, ed),
                                               (100, 400, 2020, ed), (100, 200, 2020, ip)])
        assert self._by_sender_year(df) == {(100, 2020): pytest.approx(0.75)}

    def test_all_ed_is_one_all_inpatient_is_zero(self, spark):
        from cms.transfers import TransferType
        ed, ip = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)
        df = make_node_sent_from_ed_df(spark, [(100, 200, 2020, ed), (100, 200, 2020, ed),
                                               (101, 200, 2020, ip), (101, 200, 2020, ip)])
        by = self._by_sender_year(df)
        assert by[(100, 2020)] == pytest.approx(1.0)
        assert by[(101, 2020)] == pytest.approx(0.0)

    def test_per_sender_year(self, spark):
        # Each (fromORGNPINM, fromTHRU_DT_YEAR) group computes independently; receiver 200 is shared.
        from cms.transfers import TransferType
        ed, ip = int(TransferType.edToInpatient), int(TransferType.inpatientToInpatient)
        df = make_node_sent_from_ed_df(spark, [
            (100, 200, 2020, ed), (100, 200, 2020, ip),   # 1/2
            (100, 200, 2021, ed), (100, 200, 2021, ed),   # 2/2
            (101, 200, 2020, ip),                          # 0/1
        ])
        by = self._by_sender_year(df)
        assert by[(100, 2020)] == pytest.approx(0.5)
        assert by[(100, 2021)] == pytest.approx(1.0)
        assert by[(101, 2020)] == pytest.approx(0.0)

    def test_other_type_only_is_null(self, spark):
        # a sender-year whose only transfers are a hypothetical third type has denominator 0 -> null
        df = make_node_sent_from_ed_df(spark, [(100, 200, 2020, 99)])
        assert self._by_sender_year(df)[(100, 2020)] is None


# ============================================================
# Tests for the per-type receiving volumes and proportions transferred in
# (add_nodeInVolFrom*, add_nodeProportionTransferredInFrom*) and their wrapper
# add_node_in_by_type_info. toproviderAnnualAdmissions counts all admissions, so each
# proportion is volume / toproviderAnnualAdmissions.
# ============================================================

_ED = int(TransferType.edToInpatient)
_IP = int(TransferType.inpatientToInpatient)

_NODE_IN_BY_TYPE_COLS = ["toORGNPINM", "fromTHRU_DT_YEAR", "transferType",
                         "toDSYSRTKY", "toCLAIMNO", "toTHRU_DT_DAY", "toproviderAnnualAdmissions"]


def _node_in_by_type_schema():
    return StructType([StructField(c, IntegerType(), True) for c in _NODE_IN_BY_TYPE_COLS])


def make_node_in_by_type_df(spark, rows):
    """rows: list of (toORGNPINM, fromTHRU_DT_YEAR, transferType, toDSYSRTKY, toCLAIMNO,
    toTHRU_DT_DAY, toproviderAnnualAdmissions)."""
    return spark.createDataFrame([dict(zip(_NODE_IN_BY_TYPE_COLS, r)) for r in rows],
                                 schema=_node_in_by_type_schema())


def _admissions(to, year, transferType, n, stays=100, first=0):
    """n distinct receiving admissions of one transfer type at one receiver-year."""
    return [(to, year, transferType, 1000 + c, c, 10 + c, stays) for c in range(first, first + n)]


def _by_receiver_year(df, column):
    """{(toORGNPINM, fromTHRU_DT_YEAR): value}, asserting the value is constant within each group."""
    by = {}
    for r in df.collect():
        key = (r["toORGNPINM"], r["fromTHRU_DT_YEAR"])
        assert by.setdefault(key, r[column]) == r[column]
    return by


class TestAddNodeInVolFromEd:

    def test_column_added(self, spark):
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1))
        assert "nodeInVolFromEd" in add_nodeInVolFromEd(df).columns

    def test_counts_only_ed_rows(self, spark):
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 3) + _admissions(200, 2020, _IP, 2, first=3))
        assert _by_receiver_year(add_nodeInVolFromEd(df), "nodeInVolFromEd") == {(200, 2020): 3}

    def test_zero_for_ip_only_receiver_year_in_union(self, spark):
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1) + _admissions(300, 2020, _IP, 2))
        assert _by_receiver_year(add_nodeInVolFromEd(df), "nodeInVolFromEd")[(300, 2020)] == 0

    def test_ignores_other_types(self, spark):
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, 99, 2))
        assert _by_receiver_year(add_nodeInVolFromEd(df), "nodeInVolFromEd") == {(200, 2020): 0}

    def test_receiver_years_independent(self, spark):
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 2) + _admissions(200, 2021, _ED, 1)
                                            + _admissions(300, 2020, _ED, 4))
        assert _by_receiver_year(add_nodeInVolFromEd(df), "nodeInVolFromEd") == {
            (200, 2020): 2, (200, 2021): 1, (300, 2020): 4}

    def test_ed_only_set_equals_row_count(self, spark):
        # On a single ED->IP set this is nodeInVol.
        from cms.transfers import add_nodeInVolFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 4))
        assert _by_receiver_year(add_nodeInVolFromEd(df), "nodeInVolFromEd") == {(200, 2020): 4}


class TestAddNodeInVolFromIp:

    def test_column_added(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _IP, 1))
        assert "nodeInVolFromIp" in add_nodeInVolFromIp(df).columns

    def test_counts_only_ip_rows(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 3) + _admissions(200, 2020, _IP, 2, first=3))
        assert _by_receiver_year(add_nodeInVolFromIp(df), "nodeInVolFromIp") == {(200, 2020): 2}

    def test_zero_for_ed_only_receiver_year_in_union(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1) + _admissions(300, 2020, _IP, 2))
        assert _by_receiver_year(add_nodeInVolFromIp(df), "nodeInVolFromIp")[(200, 2020)] == 0

    def test_ignores_other_types(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, 99, 2))
        assert _by_receiver_year(add_nodeInVolFromIp(df), "nodeInVolFromIp") == {(200, 2020): 0}

    def test_receiver_years_independent(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _IP, 2) + _admissions(200, 2021, _IP, 1)
                                            + _admissions(300, 2020, _IP, 4))
        assert _by_receiver_year(add_nodeInVolFromIp(df), "nodeInVolFromIp") == {
            (200, 2020): 2, (200, 2021): 1, (300, 2020): 4}

    def test_ip_only_set_equals_row_count(self, spark):
        from cms.transfers import add_nodeInVolFromIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _IP, 4))
        assert _by_receiver_year(add_nodeInVolFromIp(df), "nodeInVolFromIp") == {(200, 2020): 4}


class TestAddNodeInVolFromEdOrIp:

    def test_column_added(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1))
        assert "nodeInVolFromEdOrIp" in add_nodeInVolFromEdOrIp(df).columns

    def test_sums_ed_and_ip(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 3) + _admissions(200, 2020, _IP, 2, first=3))
        assert _by_receiver_year(add_nodeInVolFromEdOrIp(df), "nodeInVolFromEdOrIp") == {(200, 2020): 5}

    def test_admission_in_both_sets_counted_once(self, spark):
        # The same receiving admission is the to-claim of an ED->IP and an IP->IP transfer.
        from cms.transfers import add_nodeInVolFromEd, add_nodeInVolFromIp, add_nodeInVolFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1) + _admissions(200, 2020, _IP, 1))
        out = add_nodeInVolFromEdOrIp(add_nodeInVolFromIp(add_nodeInVolFromEd(df)))
        for r in out.collect():
            assert (r["nodeInVolFromEd"], r["nodeInVolFromIp"], r["nodeInVolFromEdOrIp"]) == (1, 1, 1)

    def test_ignores_other_types(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 2) + _admissions(200, 2020, 99, 1, first=2))
        assert _by_receiver_year(add_nodeInVolFromEdOrIp(df), "nodeInVolFromEdOrIp") == {(200, 2020): 2}

    def test_receiver_years_independent(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 2) + _admissions(200, 2021, _IP, 1)
                                            + _admissions(300, 2020, _IP, 3))
        assert _by_receiver_year(add_nodeInVolFromEdOrIp(df), "nodeInVolFromEdOrIp") == {
            (200, 2020): 2, (200, 2021): 1, (300, 2020): 3}


def _ed15_ip5(spark, stays=100):
    """Receiver 200 in 2020: 15 ED->IP and 5 IP->IP admissions, toproviderAnnualAdmissions = stays."""
    return make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 15, stays)
                                          + _admissions(200, 2020, _IP, 5, stays, first=15))


class TestAddNodeProportionTransferredInFromEd:

    def test_one_admission_is_its_ratio(self, spark):
        # only a denominator of 0 is null
        from cms.transfers import add_nodeInVolFromEd, add_nodeProportionTransferredInFromEd
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1, 1))
        out = add_nodeProportionTransferredInFromEd(add_nodeInVolFromEd(df))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEd")[(200, 2020)] == pytest.approx(1.0)

    def test_ratio_over_all_admissions(self, spark):
        from cms.transfers import add_nodeInVolFromEd, add_nodeProportionTransferredInFromEd
        out = add_nodeProportionTransferredInFromEd(add_nodeInVolFromEd(_ed15_ip5(spark)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEd")[(200, 2020)] == pytest.approx(0.15)

    def test_null_when_no_stays(self, spark):
        from cms.transfers import add_nodeInVolFromEd, add_nodeProportionTransferredInFromEd
        out = add_nodeProportionTransferredInFromEd(add_nodeInVolFromEd(_ed15_ip5(spark, stays=0)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEd")[(200, 2020)] is None


class TestAddNodeProportionTransferredInFromIp:

    def test_ratio_over_all_admissions(self, spark):
        from cms.transfers import add_nodeInVolFromIp, add_nodeProportionTransferredInFromIp
        out = add_nodeProportionTransferredInFromIp(add_nodeInVolFromIp(_ed15_ip5(spark)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromIp")[(200, 2020)] == pytest.approx(0.05)

    def test_null_when_no_stays(self, spark):
        from cms.transfers import add_nodeInVolFromIp, add_nodeProportionTransferredInFromIp
        out = add_nodeProportionTransferredInFromIp(add_nodeInVolFromIp(_ed15_ip5(spark, stays=0)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromIp")[(200, 2020)] is None


class TestAddNodeProportionTransferredInFromEdOrIp:

    def test_ratio_over_all_admissions(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp, add_nodeProportionTransferredInFromEdOrIp
        out = add_nodeProportionTransferredInFromEdOrIp(add_nodeInVolFromEdOrIp(_ed15_ip5(spark)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEdOrIp")[(200, 2020)] == pytest.approx(0.20)

    def test_admission_in_both_sets_counted_once(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp, add_nodeProportionTransferredInFromEdOrIp
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1, stays=10) + _admissions(200, 2020, _IP, 1, stays=10))
        out = add_nodeProportionTransferredInFromEdOrIp(add_nodeInVolFromEdOrIp(df))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEdOrIp")[(200, 2020)] == pytest.approx(0.1)

    def test_null_when_no_stays(self, spark):
        from cms.transfers import add_nodeInVolFromEdOrIp, add_nodeProportionTransferredInFromEdOrIp
        out = add_nodeProportionTransferredInFromEdOrIp(add_nodeInVolFromEdOrIp(_ed15_ip5(spark, stays=0)))
        assert _by_receiver_year(out, "nodeProportionTransferredInFromEdOrIp")[(200, 2020)] is None


class TestAddNodeInByTypeInfo:

    _ED_COLS = {"nodeInVolFromEd", "nodeProportionTransferredInFromEd"}
    _IP_COLS = {"nodeInVolFromIp", "nodeProportionTransferredInFromIp"}
    _BOTH_COLS = {"nodeInVolFromEdOrIp", "nodeProportionTransferredInFromEdOrIp", "nodeToProportionFromEd"}

    def _added(self, df, transferTypes):
        from cms.transfers import add_node_in_by_type_info
        return set(add_node_in_by_type_info(df, transferTypes=transferTypes).columns) - set(df.columns)

    def test_ed_only_adds_ed_columns(self, spark):
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 2))
        assert self._added(df, [TransferType.edToInpatient]) == self._ED_COLS

    def test_ip_only_adds_ip_columns(self, spark):
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _IP, 2))
        assert self._added(df, [TransferType.inpatientToInpatient]) == self._IP_COLS

    def test_both_add_all_columns(self, spark):
        both = [TransferType.edToInpatient, TransferType.inpatientToInpatient]
        assert self._added(_ed15_ip5(spark), both) == self._ED_COLS | self._IP_COLS | self._BOTH_COLS

    def test_both_values(self, spark):
        from cms.transfers import add_node_in_by_type_info
        out = add_node_in_by_type_info(_ed15_ip5(spark), transferTypes=[TransferType.edToInpatient, TransferType.inpatientToInpatient])
        r = out.collect()[0]
        assert (r["nodeInVolFromEd"], r["nodeInVolFromIp"], r["nodeInVolFromEdOrIp"]) == (15, 5, 20)
        assert r["nodeProportionTransferredInFromEd"] == pytest.approx(0.15)
        assert r["nodeProportionTransferredInFromIp"] == pytest.approx(0.05)
        assert r["nodeProportionTransferredInFromEdOrIp"] == pytest.approx(0.20)
        assert r["nodeToProportionFromEd"] == pytest.approx(0.75)

    @pytest.mark.parametrize("transferTypes", [[], [1], ["edToInpatient"]])
    def test_rejects_empty_or_non_member(self, spark, transferTypes):
        from cms.transfers import add_node_in_by_type_info
        df = make_node_in_by_type_df(spark, _admissions(200, 2020, _ED, 1))
        with pytest.raises(ValueError):
            add_node_in_by_type_info(df, transferTypes=transferTypes)


# ============================================================
# Tests for add_dyad_distance_info -- coordinates of the dyad's two
# hospitals from a geocoded node list, geodesic distance, and driving
# distance/time from the (here pre-cached) Google Routes API.
# ============================================================

class TestAddDyadDistanceInfo:

    def test_distances(self, spark, tmp_path):
        import geocoding
        from cms.transfers import add_dyad_distance_info
        columbus, cleveland = (39.9612, -82.9988), (41.4993, -81.6944)
        cache = {geocoding.get_route_key(*columbus, *cleveland):
                     geocoding.parse_route_response({"routes": [{"distanceMeters": 228000, "duration": "7920s"}]})}
        geocoding.write_json_cache(cache, geocoding.get_routes_cache_filename(str(tmp_path)))
        nodesDF = spark.createDataFrame(
            [("100", "COLUMBUS ADDRESS") + columbus, ("200", "CLEVELAND ADDRESS") + cleveland, ("300", "NOWHERE", None, None)],
            "ORGNPINM string, providerAddress string, providerLat double, providerLng double")
        transfersDF = spark.createDataFrame([("a1", "100", "200", 2020), ("a2", "100", "200", 2021), ("a3", "100", "300", 2020)],
                                            "fromCLAIMNO string, fromORGNPINM string, toORGNPINM string, fromTHRU_DT_YEAR int")
        result = add_dyad_distance_info(transfersDF, nodesDF, str(tmp_path), maxCalls=0)
        rows = {r["fromCLAIMNO"]: r for r in result.collect()}
        assert len(rows) == 3
        assert result.columns[:len(transfersDF.columns)] == transfersDF.columns
        assert abs(rows["a1"]["dyadGeodesicDistanceKm"] - 203) / 203 < 0.01
        assert rows["a1"]["fromproviderLat"] == columbus[0] and rows["a1"]["toproviderLng"] == cleveland[1]
        assert rows["a2"]["dyadDrivingDistanceKm"] == 228.0 and rows["a2"]["dyadDrivingTimeMin"] == 132.0
        assert rows["a2"]["dyadDrivingStatus"] == "OK"
        assert rows["a3"]["dyadGeodesicDistanceKm"] is None and rows["a3"]["dyadDrivingDistanceKm"] is None
        added = [c for c in result.columns if c not in transfersDF.columns]
        assert added == ["fromproviderLat", "fromproviderLng", "toproviderLat", "toproviderLng", "dyadGeodesicDistanceKm",
                         "dyadDrivingDistanceKm", "dyadDrivingTimeMin", "dyadDrivingStatus"]


# ============================================================
# Tests for add_node_distance_info -- per provider-year means of the
# dyad distances over its transfers out and in.
# ============================================================

def make_node_distance_df(spark, rows):
    """rows: (fromCLAIMNO, fromORGNPINM, toORGNPINM, fromTHRU_DT_YEAR, km); km fills the three dyad distance columns."""
    return spark.createDataFrame([r[:4] + (r[4], r[4], r[4]) for r in rows],
                                 "fromCLAIMNO string, fromORGNPINM string, toORGNPINM string, fromTHRU_DT_YEAR int, "
                                 "dyadGeodesicDistanceKm double, dyadDrivingDistanceKm double, dyadDrivingTimeMin double")


class TestAddNodeDistanceInfo:

    _MEASURES = ("GeodesicDistanceKm", "DrivingDistanceKm", "DrivingTimeMin")

    def test_adds_six_columns(self, spark):
        from cms.transfers import add_node_distance_info
        df = make_node_distance_df(spark, [("a1", "100", "200", 2020, 10.0)])
        added = set(add_node_distance_info(df).columns) - set(df.columns)
        assert added == {f"node{side}{m}Mean" for side in ("From", "To") for m in self._MEASURES}

    def test_from_side_is_transfer_weighted_per_year(self, spark):
        # sender 100 in 2020: two transfers to 200 at 10 km and one to 300 at 40 km -> 20 (a mean over dyads would
        # give 25); its 2021 transfer and sender 101's transfer to 200 are other groups
        from cms.transfers import add_node_distance_info
        df = make_node_distance_df(spark, [("a1", "100", "200", 2020, 10.0), ("a2", "100", "200", 2020, 10.0),
                                           ("a3", "100", "300", 2020, 40.0), ("a4", "100", "200", 2021, 70.0),
                                           ("a5", "101", "200", 2020, 5.0)])
        rows = {r["fromCLAIMNO"]: r for r in add_node_distance_info(df).collect()}
        for c in ("a1", "a2", "a3"):
            for m in self._MEASURES:
                assert rows[c][f"nodeFrom{m}Mean"] == pytest.approx(20.0)
        assert rows["a4"]["nodeFromDrivingDistanceKmMean"] == pytest.approx(70.0)
        assert rows["a5"]["nodeFromDrivingDistanceKmMean"] == pytest.approx(5.0)

    def test_to_side_per_receiver_year(self, spark):
        # receiver 200 in 2020 gets 10, 10 (from 100) and 5 (from 101) -> 25/3; receiver 300 gets 40
        from cms.transfers import add_node_distance_info
        df = make_node_distance_df(spark, [("a1", "100", "200", 2020, 10.0), ("a2", "100", "200", 2020, 10.0),
                                           ("a3", "100", "300", 2020, 40.0), ("a5", "101", "200", 2020, 5.0)])
        rows = {r["fromCLAIMNO"]: r for r in add_node_distance_info(df).collect()}
        assert rows["a5"]["nodeToDrivingDistanceKmMean"] == pytest.approx(25.0 / 3.0)
        assert rows["a3"]["nodeToDrivingDistanceKmMean"] == pytest.approx(40.0)

    def test_nulls_skipped_and_all_null_is_null(self, spark):
        # sender 100: 10 km and a transfer without a route -> 10; sender 101: only a transfer without a route -> null
        from cms.transfers import add_node_distance_info
        df = make_node_distance_df(spark, [("a1", "100", "200", 2020, 10.0), ("a2", "100", "300", 2020, None),
                                           ("a3", "101", "400", 2020, None)])
        rows = {r["fromCLAIMNO"]: r for r in add_node_distance_info(df).collect()}
        assert rows["a2"]["nodeFromDrivingDistanceKmMean"] == pytest.approx(10.0)
        assert rows["a3"]["nodeFromDrivingDistanceKmMean"] is None
        assert rows["a3"]["nodeToDrivingDistanceKmMean"] is None


# ============================================================
# Tests for add_provider_annual_info / add_provider_block_group_info /
# add_dyad_annual_info -- provider and dyad tables joined back onto
# the transfers (sepsis-transfers.py section 05).
# ============================================================

def make_annual_transfers_df(spark):
    return spark.createDataFrame([("c1", "100", "200", 2020, ["100", "200", "2020"]),
                                  ("c2", "100", "200", 2021, ["100", "200", "2021"]),
                                  ("c3", "300", "100", 2020, ["300", "100", "2020"])],
                                 "fromCLAIMNO string, fromORGNPINM string, toORGNPINM string, fromTHRU_DT_YEAR int, dyad array<string>")


class TestAddProviderAnnualInfo:

    def test_both_sides_in_the_transfer_year(self, spark):
        from cms.transfers import add_provider_annual_info
        transfersDF = make_annual_transfers_df(spark)
        # 200 has no 2021 row; 100 is the receiving side of c3
        infoDF = spark.createDataFrame([("100", 2020, 10, 1), ("100", 2021, 11, 0), ("200", 2020, 20, 1), ("300", 2020, 30, 1)],
                                       "ORGNPINM string, THRU_DT_YEAR int, providerVol int, providerCap int")
        result = add_provider_annual_info(transfersDF, infoDF)
        assert result.columns == transfersDF.columns + ["fromproviderVol", "fromproviderCap", "toproviderVol", "toproviderCap"]
        rows = {r["fromCLAIMNO"]: r for r in result.collect()}
        assert len(rows) == 3
        assert (rows["c1"]["fromproviderVol"], rows["c1"]["toproviderVol"]) == (10, 20)
        assert (rows["c2"]["fromproviderVol"], rows["c2"]["toproviderVol"]) == (11, None)
        assert (rows["c3"]["fromproviderVol"], rows["c3"]["toproviderVol"], rows["c3"]["toproviderCap"]) == (30, 10, 1)

    def test_guards(self, spark):
        from cms.transfers import add_provider_annual_info
        transfersDF = make_annual_transfers_df(spark)
        infoDF = spark.createDataFrame([("100", 2020, 10)], "ORGNPINM string, THRU_DT_YEAR int, providerVol int")
        once = add_provider_annual_info(transfersDF, infoDF)
        with pytest.raises(ValueError, match="already has fromproviderVol, toproviderVol"):
            add_provider_annual_info(once, infoDF)
        with pytest.raises(ValueError, match="no THRU_DT_YEAR"):
            add_provider_annual_info(transfersDF, infoDF.drop("THRU_DT_YEAR"))


class TestAddProviderBlockGroupInfo:

    def test_columns(self, spark):
        from cms.transfers import add_provider_block_group_info
        transfersDF = make_annual_transfers_df(spark)
        nodesDF = spark.createDataFrame(
            [("100", "ADDR A", 39.9, -83.0, "390490040001", 55, 2, 6), ("200", "ADDR B", 41.5, -81.7, "390351972001", 90, 1, 9),
             ("300", None, None, None, None, None, None, None)],
            "ORGNPINM string, providerAddress string, providerLat double, providerLng double, providerCensusBlockGroup string, "
            "providerAdiNatRank int, providerAdiNatRankGroup int, providerAdiStaRank int")
        result = add_provider_block_group_info(transfersDF, nodesDF)
        added = [c for c in result.columns if c not in transfersDF.columns]
        assert added == ["fromproviderCensusBlockGroup", "fromproviderAdiNatRank", "fromproviderAdiNatRankGroup", "fromproviderAdiStaRank",
                         "toproviderCensusBlockGroup", "toproviderAdiNatRank", "toproviderAdiNatRankGroup", "toproviderAdiStaRank"]
        rows = {r["fromCLAIMNO"]: r for r in result.collect()}
        assert len(rows) == 3
        assert rows["c1"]["fromproviderCensusBlockGroup"] == "390490040001" and rows["c1"]["toproviderAdiNatRank"] == 90
        assert rows["c3"]["fromproviderAdiNatRank"] is None and rows["c3"]["toproviderAdiStaRank"] == 6


class TestAddDyadAnnualInfo:

    def test_suffix(self, spark):
        from cms.transfers import add_dyad_annual_info
        transfersDF = make_annual_transfers_df(spark)
        infoDF = spark.createDataFrame([(["100", "200", "2020"], 5, 0.5), (["300", "100", "2020"], 7, 0.25)],
                                       "dyad array<string>, dyadTransferVol int, nodeHhi double")
        result = add_dyad_annual_info(transfersDF, infoDF, suffix="AllTransfers")
        assert result.columns == transfersDF.columns + ["dyadTransferVolAllTransfers", "nodeHhiAllTransfers"]
        rows = {r["fromCLAIMNO"]: r for r in result.collect()}
        assert len(rows) == 3
        assert rows["c1"]["dyadTransferVolAllTransfers"] == 5 and rows["c3"]["nodeHhiAllTransfers"] == 0.25
        assert rows["c2"]["dyadTransferVolAllTransfers"] is None

    def test_guards(self, spark):
        from cms.transfers import add_dyad_annual_info
        transfersDF = make_annual_transfers_df(spark)
        infoDF = spark.createDataFrame([(["100", "200", "2020"], 5)], "dyad array<string>, dyadTransferVol int")
        once = add_dyad_annual_info(transfersDF, infoDF, suffix="AllTransfers")
        with pytest.raises(ValueError, match="already has dyadTransferVolAllTransfers"):
            add_dyad_annual_info(once, infoDF, suffix="AllTransfers")
        with pytest.raises(ValueError, match="suffix"):
            add_dyad_annual_info(transfersDF, infoDF, suffix="")


# ============================================================
# The node windows key on a provider and the year: on transfers that differ in the sending provider, the receiving
# provider or the year alone, each node column is its aggregate over exactly that key.
# ============================================================

#two senders, two receivers, two years: from, to, year, toevt, transfertpa, fromed, fromct, frommri, toed, toct, tomri,
#geodesic km; the values make every aggregate differ once any one key is left out (the test checks it)
_keyedTransfers = [(100, 200, 2019, 1, 0, 1, 1, 0, 1, 0, 0, 10.0),
                   (100, 201, 2019, 0, 1, 0, 1, 1, 0, 1, 0, 25.0),
                   (101, 200, 2019, 1, 0, 1, 0, 0, 0, 0, 1, 31.0),
                   (100, 200, 2020, 0, 1, 0, 0, 1, 1, 1, 1, 40.0),
                   (101, 201, 2020, 0, 0, 0, 0, 0, 0, 0, 0, 52.0),
                   (101, 200, 2020, 1, 1, 1, 1, 1, 1, 0, 1, 67.0)]
_nodeKeys = {"From": ["fromORGNPINM", "fromTHRU_DT_YEAR"], "To": ["toORGNPINM", "fromTHRU_DT_YEAR"]}


def _keyed_transfers_df(spark):
    from cms.transfers import add_transferEvtOrTpa
    columns = ("fromORGNPINM int, toORGNPINM int, fromTHRU_DT_YEAR int, toevt int, transfertpa int, fromed int, fromct int, "
               "frommri int, toed int, toct int, tomri int, dyadGeodesicDistanceKm double")
    df = (spark.createDataFrame(_keyedTransfers, columns)
               .withColumn("fromCLAIMNO", F.concat_ws("-", "fromORGNPINM", "toORGNPINM", "fromTHRU_DT_YEAR"))
               .withColumn("toTHRU_DT_YEAR", F.col("fromTHRU_DT_YEAR"))
               .withColumn("dyadDrivingDistanceKm", F.col("dyadGeodesicDistanceKm") * 1.5)
               .withColumn("dyadDrivingTimeMin", F.col("dyadGeodesicDistanceKm") * 0.8))
    return _add_treatment_groups(add_transferEvtOrTpa(df))


def _node_reference(rows, keys, source, stat):
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r[source])
    aggregate = {"Vol": sum, "Mean": lambda v: sum(v) / len(v), "Set": lambda v: sorted(set(v)), "Size": lambda v: len(set(v))}[stat]
    return {r["fromCLAIMNO"]: aggregate(groups[tuple(r[k] for k in keys)]) for r in rows}


_treatments = [("Evt", "toevt"), ("Tpa", "transfertpa")]
_groups = ["TpaOnly", "EvtOnly", "EvtAndTpa", "NoEvtNorTpa"]
#(function, column, side, input column, aggregate)
_nodeColumns = ([("add_node_stroke_treatment_info", f"node{side}{name}{stat}", side, source, stat)
                 for side in _nodeKeys for (name, source) in _treatments for stat in ("Vol", "Mean")] +
                [("add_node_evtOrTpa_info", f"node{side}EvtOrTpa{stat}", side, "transferEvtOrTpa", stat)
                 for side in _nodeKeys for stat in ("Vol", "Mean")] +
                [("add_node_treatment_group_info", f"node{side}{group}{stat}", side, f"transfer{group}", stat)
                 for side in _nodeKeys for group in _groups for stat in ("Vol", "Mean")] +
                [("add_node_revenue_info", f"node{side}{name}{stat}", side, f"{side.lower()}{name.lower()}", stat)
                 for side in _nodeKeys for name in ("Ed", "Ct", "Mri") for stat in ("Vol", "Mean")] +
                [("add_node_distance_info", f"node{side}{measure}Mean", side, f"dyad{measure}", "Mean")
                 for side in _nodeKeys for measure in ("GeodesicDistanceKm", "DrivingDistanceKm", "DrivingTimeMin")] +
                [("add_node_from_to_info", f"nodeFrom{stat}OfToNodes", "From", "toORGNPINM", stat) for stat in ("Set", "Size")] +
                [("add_node_from_to_info", f"nodeTo{stat}OfFromNodes", "To", "fromORGNPINM", stat) for stat in ("Set", "Size")])


@pytest.mark.parametrize("function, column, side, source, stat", _nodeColumns, ids=[c[1] for c in _nodeColumns])
def test_node_column_is_its_aggregate_over_provider_and_year(spark, function, column, side, source, stat):
    import cms.transfers as transfersF
    df = _keyed_transfers_df(spark)
    rows = [r.asDict() for r in df.collect()]
    expected = _node_reference(rows, _nodeKeys[side], source, stat)
    #the input tells the keys apart: without any one of them the aggregate is another
    for left in _nodeKeys[side]:
        assert _node_reference(rows, [k for k in _nodeKeys[side] if k != left], source, stat) != expected, left
    got = {r["fromCLAIMNO"]: (sorted(r[column]) if stat == "Set" else r[column]) for r in getattr(transfersF, function)(df).collect()}
    assert got == (pytest.approx(expected) if stat == "Mean" else expected)


def test_newDyad_marks_the_first_year_of_each_pair(spark):
    from cms.transfers import add_newDyad
    df = _keyed_transfers_df(spark)
    rows = [r.asDict() for r in df.collect()]
    first = {}
    for r in rows:
        pair = (r["fromORGNPINM"], r["toORGNPINM"])
        first[pair] = min(first.get(pair, r["fromTHRU_DT_YEAR"]), r["fromTHRU_DT_YEAR"])
    expected = {r["fromCLAIMNO"]: int(r["fromTHRU_DT_YEAR"] == first[(r["fromORGNPINM"], r["toORGNPINM"])]) for r in rows}
    #(101, 201) starts in 2020, after both 101's and 201's other pairs
    assert sorted(expected.values()) == [0, 0, 1, 1, 1, 1]
    assert {r["fromCLAIMNO"]: r["newDyad"] for r in add_newDyad(df).collect()} == expected
