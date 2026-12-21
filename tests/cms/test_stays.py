import pytest
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


# ============================================================
# Helper to build a DataFrame using the real cms.schemas ipBase schema,
# padding unspecified fields with NULL. (Mirrors the helper used in
# test_base.py — duplicated here to keep test files self-contained.)
# ============================================================

def make_real_claim_df(spark, claim_type, rows):
    from cms.schemas import schemas
    schema = schemas[claim_type]
    field_names = [f.name for f in schema.fields]
    padded = [{name: r.get(name) for name in field_names} for r in rows]
    return spark.createDataFrame(padded, schema=schema)


# ============================================================
# End-to-end pipeline helper for septic-shock annual volume:
#   real ipBase claims (THRU_DT + ICD_DGNS_CD1..25)
#   -> add_through_date_info                         (derives THRU_DT_YEAR)
#   -> add_dgnsCodeAll                               (collapses 25 dgns cols -> array)
#   -> add_septicShock                               (R6521-derived septicShock flag)
#   -> add_providerAnnualVolume(col="septicShock")   (window sum per ORGNPINM x year)
# ============================================================

def _run_septic_shock_vol_pipeline(spark, rows):
    """rows: list of dicts. Each must specify CLAIMNO, ORGNPINM, THRU_DT, and
    optionally ICD_DGNS_CD1 (= 'R6521' for a septic-shock case; any other
    value or omission for a non-septic-shock claim)."""
    from cms.utilities import add_through_date_info
    from cms.base import add_dgnsCodeAll, add_septicShock
    from cms.stays import add_providerAnnualVolume
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_through_date_info(df)
    df = add_dgnsCodeAll(df)
    df = add_septicShock(df)
    df = add_providerAnnualVolume(df, col="septicShock")
    return df


def _row(claimno, orgnpinm, thru_dt, is_septic_shock):
    """Build a single ipBase row dict. R6521 is the ICD-10 code for septic shock
    that add_septicShockDgns matches on."""
    return {
        "DSYSRTKY": claimno,  # one beneficiary per claim is fine for these tests
        "CLAIMNO": claimno,
        "ORGNPINM": orgnpinm,
        "THRU_DT": thru_dt,
        "ICD_DGNS_CD1": "R6521" if is_septic_shock else "I10",
    }


# ============================================================
# End-to-end tests for septic-shock annual volume via add_providerAnnualVolume
# ============================================================

class TestAddProviderSepticShockAnnualVolume:

    def test_single_provider_single_year_all_septic_shock(self, spark):
        rows = [_row(i, 100, 20200115, True) for i in range(1, 5)]  # 4 claims, all R6521
        df = _run_septic_shock_vol_pipeline(spark, rows)
        result = df.collect()
        # Sanity: pipeline produced a septicShock=1 on every row
        assert all(r["septicShock"] == 1 for r in result)
        assert all(r["providerSepticShockAnnualVolume"] == 4 for r in result)

    def test_single_provider_single_year_mixed(self, spark):
        # 3 of 5 claims for provider 100 in 2020 have R6521.
        rows = [
            _row(1, 100, 20200115, True),
            _row(2, 100, 20200120, False),
            _row(3, 100, 20200201, True),
            _row(4, 100, 20200305, False),
            _row(5, 100, 20200410, True),
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        result = df.collect()
        assert all(r["providerSepticShockAnnualVolume"] == 3 for r in result)

    def test_all_non_septic_shock_returns_zero(self, spark):
        rows = [_row(i, 100, 20200115, False) for i in range(1, 5)]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        result = df.collect()
        assert all(r["septicShock"] == 0 for r in result)
        assert all(r["providerSepticShockAnnualVolume"] == 0 for r in result)

    def test_two_providers_same_year_counted_independently(self, spark):
        # Provider 100 has 2 septic-shock cases, provider 200 has 1.
        rows = [
            _row(1, 100, 20200115, True),
            _row(2, 100, 20200120, True),
            _row(3, 100, 20200201, False),
            _row(4, 200, 20200115, True),
            _row(5, 200, 20200120, False),
            _row(6, 200, 20200201, False),
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        by_claim = {r["CLAIMNO"]: r["providerSepticShockAnnualVolume"] for r in df.collect()}
        for cn in (1, 2, 3):
            assert by_claim[cn] == 2
        for cn in (4, 5, 6):
            assert by_claim[cn] == 1

    def test_same_provider_different_years_counted_independently(self, spark):
        # 2020: 2 septic shock; 2021: 1 septic shock.
        rows = [
            _row(1, 100, 20200115, True),
            _row(2, 100, 20200201, True),
            _row(3, 100, 20200305, False),
            _row(4, 100, 20210110, True),
            _row(5, 100, 20210410, False),
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        by_claim = {r["CLAIMNO"]: r["providerSepticShockAnnualVolume"] for r in df.collect()}
        assert by_claim[1] == 2 and by_claim[2] == 2 and by_claim[3] == 2  # 2020
        assert by_claim[4] == 1 and by_claim[5] == 1                       # 2021

    def test_value_broadcast_to_every_row_in_partition(self, spark):
        # Window function: the volume is attached to every row in the partition,
        # not just the rows with septicShock=1.
        rows = [
            _row(1, 100, 20200115, False),
            _row(2, 100, 20200120, False),
            _row(3, 100, 20200201, True),
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        vols = [r["providerSepticShockAnnualVolume"] for r in df.collect()]
        assert vols == [1, 1, 1]

    def test_r6521_in_later_dgns_position_still_counted(self, spark):
        # add_septicShockDgns inspects all 25 ICD_DGNS_CD columns via add_dgnsCodeAll.
        # Putting R6521 in ICD_DGNS_CD7 should still derive septicShock=1.
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 1, "ORGNPINM": 100, "THRU_DT": 20200115,
             "ICD_DGNS_CD1": "I10", "ICD_DGNS_CD7": "R6521"},
            {"DSYSRTKY": 2, "CLAIMNO": 2, "ORGNPINM": 100, "THRU_DT": 20200120,
             "ICD_DGNS_CD1": "I10"},
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        assert by_claim[1]["septicShock"] == 1
        assert by_claim[2]["septicShock"] == 0
        assert by_claim[1]["providerSepticShockAnnualVolume"] == 1
        assert by_claim[2]["providerSepticShockAnnualVolume"] == 1  # window broadcasts

    def test_full_grid_multiple_providers_and_years(self, spark):
        # 100/2020 -> 3 septic shock, 100/2021 -> 1, 200/2020 -> 0, 200/2021 -> 4.
        rows = (
            [_row(i, 100, 20200115, True) for i in range(1, 4)]                  # 1,2,3
            + [_row(4, 100, 20210110, True), _row(5, 100, 20210410, False)]      # 4,5
            + [_row(6, 200, 20200115, False), _row(7, 200, 20200201, False)]     # 6,7
            + [_row(i, 200, 20210110, True) for i in range(8, 12)]               # 8,9,10,11
        )
        df = _run_septic_shock_vol_pipeline(spark, rows)
        by_claim = {r["CLAIMNO"]: r["providerSepticShockAnnualVolume"] for r in df.collect()}
        for cn in (1, 2, 3):
            assert by_claim[cn] == 3
        for cn in (4, 5):
            assert by_claim[cn] == 1
        for cn in (6, 7):
            assert by_claim[cn] == 0
        for cn in (8, 9, 10, 11):
            assert by_claim[cn] == 4

    def test_aggregate_septic_shock_rate(self, spark):
        # End-to-end aggregate check: in a 10-claim cohort with 4 R6521 cases,
        # sum(septicShock) == 4 and the volume on those rows reflects the
        # per-(provider,year) totals computed from the same flag.
        rows = [
            _row(1, 100, 20200115, True),
            _row(2, 100, 20200120, True),
            _row(3, 100, 20200201, False),
            _row(4, 100, 20200305, True),
            _row(5, 100, 20200410, False),
            _row(6, 200, 20200115, True),
            _row(7, 200, 20200120, False),
            _row(8, 200, 20200201, False),
            _row(9, 200, 20200305, False),
            _row(10, 200, 20200410, False),
        ]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        assert df.agg(F.sum("septicShock")).collect()[0][0] == 4
        # Provider 100: 3 septic shock; provider 200: 1 septic shock.
        by_claim = {r["CLAIMNO"]: r["providerSepticShockAnnualVolume"] for r in df.collect()}
        for cn in (1, 2, 3, 4, 5):
            assert by_claim[cn] == 3
        for cn in (6, 7, 8, 9, 10):
            assert by_claim[cn] == 1

    def test_column_added_and_inputs_preserved(self, spark):
        rows = [_row(1, 100, 20200115, True)]
        df = _run_septic_shock_vol_pipeline(spark, rows)
        # New column from the function under test.
        assert "providerSepticShockAnnualVolume" in df.columns
        # Upstream-derived columns survived.
        for col in ["THRU_DT_YEAR", "dgnsCodeAll", "septicShock"]:
            assert col in df.columns
        # Originals from the real ipBase schema preserved.
        for col in ["DSYSRTKY", "CLAIMNO", "ORGNPINM", "THRU_DT"]:
            assert col in df.columns


# ============================================================
# End-to-end pipeline helper for add_providerAnnualCapability:
#   real ipBase claims (THRU_DT + ICD_PRCDR_CD1..25)
#   -> add_through_date_info       (derives THRU_DT_YEAR)
#   -> add_prcdrCodeAll            (collapses 25 prcdr cols -> array)
#   -> add_<capability>            (derives the binary flag from procedure codes)
#   -> add_providerAnnualCapability(df, col=<flag>)
# ============================================================

# Procedure codes that trigger each binary capability flag in cms.base.
_CAPABILITY_PROCEDURES = {
    "imv":  "5A1935Z",  # invasive mechanical ventilation
    "rrt":  "5A1D90Z",  # renal replacement therapy (any 5A1D*)
    "ecmo": "5A1522F",  # extracorporeal membrane oxygenation
}

# Maps the capability flag name to the upstream function that derives it.
def _capability_deriver(flag):
    from cms.base import add_imv, add_rrt, add_ecmo
    return {"imv": add_imv, "rrt": add_rrt, "ecmo": add_ecmo}[flag]


def _run_capability_pipeline(spark, rows, flag, capability_fn=None):
    """rows: list of dicts. Each must specify CLAIMNO, ORGNPINM, THRU_DT, and
    optionally ICD_PRCDR_CD1 (= the capability's procedure code for a positive
    claim, anything else / omission for a negative claim).
    flag: one of 'imv', 'rrt', 'ecmo'.
    capability_fn: the cms.stays function that derives the provider capability
    column; defaults to add_providerAnnualCapability."""
    from cms.utilities import add_through_date_info
    from cms.base import add_prcdrCodeAll
    from cms.stays import add_providerAnnualCapability
    if capability_fn is None:
        capability_fn = add_providerAnnualCapability
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_through_date_info(df)
    df = add_prcdrCodeAll(df)
    df = _capability_deriver(flag)(df)
    df = capability_fn(df, col=flag)
    return df


def _cap_row(claimno, orgnpinm, thru_dt, flag, has_capability):
    """Build a single ipBase row. Sets ICD_PRCDR_CD1 to the capability's
    procedure code when has_capability is True; otherwise to an unrelated code."""
    return {
        "DSYSRTKY": claimno,
        "CLAIMNO": claimno,
        "ORGNPINM": orgnpinm,
        "THRU_DT": thru_dt,
        "ICD_PRCDR_CD1": _CAPABILITY_PROCEDURES[flag] if has_capability else "00H00MZ",
    }


# ============================================================
# End-to-end tests for add_providerAnnualCapability
# ============================================================

class TestAddProviderAnnualCapability:

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_capability_column_name_follows_convention(self, spark, flag):
        # providerImvAnnualCapability / providerRrtAnnualCapability / providerEcmoAnnualCapability
        df = _run_capability_pipeline(spark, [_cap_row(1, 100, 20200115, flag, True)], flag)
        expected = "provider" + flag[0].upper() + flag[1:] + "AnnualCapability"
        assert expected in df.columns

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_provider_with_at_least_one_positive_row_has_capability_1(self, spark, flag):
        # 3 claims for the same provider/year; only one carries the procedure code.
        rows = [
            _cap_row(1, 100, 20200115, flag, False),
            _cap_row(2, 100, 20200120, flag, True),   # the positive one
            _cap_row(3, 100, 20200201, flag, False),
        ]
        df = _run_capability_pipeline(spark, rows, flag)
        cap_col = "provider" + flag[0].upper() + flag[1:] + "AnnualCapability"
        # The window-max broadcasts capability=1 to every row in (100, 2020).
        for r in df.collect():
            assert r[cap_col] == 1

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_provider_with_no_positive_rows_has_capability_0(self, spark, flag):
        rows = [_cap_row(i, 100, 20200115, flag, False) for i in range(1, 4)]
        df = _run_capability_pipeline(spark, rows, flag)
        cap_col = "provider" + flag[0].upper() + flag[1:] + "AnnualCapability"
        for r in df.collect():
            assert r[cap_col] == 0

    def test_capability_set_independently_per_year(self, spark):
        # Provider 100 has IMV in 2020 but not 2021.
        rows = [
            _cap_row(1, 100, 20200115, "imv", True),
            _cap_row(2, 100, 20200201, "imv", False),
            _cap_row(3, 100, 20210110, "imv", False),
            _cap_row(4, 100, 20210410, "imv", False),
        ]
        df = _run_capability_pipeline(spark, rows, "imv")
        by_claim = {r["CLAIMNO"]: r["providerImvAnnualCapability"] for r in df.collect()}
        # 2020 partition: capability=1 (at least one row had it)
        assert by_claim[1] == 1 and by_claim[2] == 1
        # 2021 partition: capability=0 (no rows had it)
        assert by_claim[3] == 0 and by_claim[4] == 0

    def test_capability_set_independently_per_provider(self, spark):
        # Provider 100 has IMV, provider 200 does not (same year).
        rows = [
            _cap_row(1, 100, 20200115, "imv", True),
            _cap_row(2, 100, 20200201, "imv", False),
            _cap_row(3, 200, 20200115, "imv", False),
            _cap_row(4, 200, 20200201, "imv", False),
        ]
        df = _run_capability_pipeline(spark, rows, "imv")
        by_claim = {r["CLAIMNO"]: r["providerImvAnnualCapability"] for r in df.collect()}
        assert by_claim[1] == 1 and by_claim[2] == 1
        assert by_claim[3] == 0 and by_claim[4] == 0

    def test_capability_broadcast_to_every_row_in_partition(self, spark):
        # Even rows with the flag=0 carry the partition's max.
        rows = [
            _cap_row(1, 100, 20200115, "rrt", False),
            _cap_row(2, 100, 20200120, "rrt", False),
            _cap_row(3, 100, 20200305, "rrt", True),
        ]
        df = _run_capability_pipeline(spark, rows, "rrt")
        caps = [r["providerRrtAnnualCapability"] for r in df.collect()]
        assert caps == [1, 1, 1]

    def test_full_grid_imv_capability(self, spark):
        # 100/2020 has IMV; 100/2021 does not; 200/2020 does not; 200/2021 has IMV.
        rows = [
            _cap_row(1, 100, 20200115, "imv", True),
            _cap_row(2, 100, 20200201, "imv", False),
            _cap_row(3, 100, 20210110, "imv", False),
            _cap_row(4, 100, 20210410, "imv", False),
            _cap_row(5, 200, 20200115, "imv", False),
            _cap_row(6, 200, 20200201, "imv", False),
            _cap_row(7, 200, 20210110, "imv", True),
            _cap_row(8, 200, 20210410, "imv", False),
        ]
        df = _run_capability_pipeline(spark, rows, "imv")
        by_claim = {r["CLAIMNO"]: r["providerImvAnnualCapability"] for r in df.collect()}
        # 100/2020 -> 1
        assert by_claim[1] == 1 and by_claim[2] == 1
        # 100/2021 -> 0
        assert by_claim[3] == 0 and by_claim[4] == 0
        # 200/2020 -> 0
        assert by_claim[5] == 0 and by_claim[6] == 0
        # 200/2021 -> 1
        assert by_claim[7] == 1 and by_claim[8] == 1

    def test_capability_in_later_prcdr_position_still_counted(self, spark):
        # add_imvPrcdr inspects all 25 ICD_PRCDR_CD columns via add_prcdrCodeAll.
        # Putting the IMV code in ICD_PRCDR_CD9 should still derive imv=1.
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 1, "ORGNPINM": 100, "THRU_DT": 20200115,
             "ICD_PRCDR_CD1": "00H00MZ", "ICD_PRCDR_CD9": "5A1935Z"},
            {"DSYSRTKY": 2, "CLAIMNO": 2, "ORGNPINM": 100, "THRU_DT": 20200201,
             "ICD_PRCDR_CD1": "00H00MZ"},
        ]
        df = _run_capability_pipeline(spark, rows, "imv")
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        assert by_claim[1]["imv"] == 1
        assert by_claim[2]["imv"] == 0
        # Capability is the partition max -> both rows show capability=1.
        assert by_claim[1]["providerImvAnnualCapability"] == 1
        assert by_claim[2]["providerImvAnnualCapability"] == 1

    def test_input_flag_column_preserved(self, spark):
        # The original binary column (imv) is untouched; capability is a new column.
        df = _run_capability_pipeline(spark, [_cap_row(1, 100, 20200115, "imv", True)], "imv")
        assert "imv" in df.columns
        assert "providerImvAnnualCapability" in df.columns
        row = df.collect()[0]
        assert row["imv"] == 1
        assert row["providerImvAnnualCapability"] == 1


# ============================================================
# End-to-end tests for add_providerEverCapability
#   Forward-propagating (cumulative) variant: once a provider performs the
#   procedure in any year, every year from then on is flagged 1; it never
#   resets, but does NOT propagate backward to earlier years.
# ============================================================

def _run_ever_capability_pipeline(spark, rows, flag):
    from cms.stays import add_providerEverCapability
    return _run_capability_pipeline(spark, rows, flag, capability_fn=add_providerEverCapability)


class TestAddProviderEverCapability:

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_capability_column_name_follows_convention(self, spark, flag):
        # providerImvEverCapability / providerRrtEverCapability / providerEcmoEverCapability
        df = _run_ever_capability_pipeline(spark, [_cap_row(1, 100, 20200115, flag, True)], flag)
        expected = "provider" + flag[0].upper() + flag[1:] + "EverCapability"
        assert expected in df.columns

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_capability_propagates_forward_to_later_years(self, spark, flag):
        # Provider 100 performs the procedure in 2018 only; 2019 and 2020 are idle.
        rows = [
            _cap_row(1, 100, 20180115, flag, True),
            _cap_row(2, 100, 20190201, flag, False),
            _cap_row(3, 100, 20200305, flag, False),
        ]
        df = _run_ever_capability_pipeline(spark, rows, flag)
        cap_col = "provider" + flag[0].upper() + flag[1:] + "EverCapability"
        by_claim = {r["CLAIMNO"]: r[cap_col] for r in df.collect()}
        # 2018 sets it; 2019 and 2020 carry it forward.
        assert by_claim[1] == 1
        assert by_claim[2] == 1
        assert by_claim[3] == 1

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_capability_does_not_propagate_backward(self, spark, flag):
        # Provider 100 is idle in 2018, first performs the procedure in 2019.
        rows = [
            _cap_row(1, 100, 20180115, flag, False),
            _cap_row(2, 100, 20190201, flag, True),
            _cap_row(3, 100, 20200305, flag, False),
        ]
        df = _run_ever_capability_pipeline(spark, rows, flag)
        cap_col = "provider" + flag[0].upper() + flag[1:] + "EverCapability"
        by_claim = {r["CLAIMNO"]: r[cap_col] for r in df.collect()}
        # 2018 predates the first capable year -> 0
        assert by_claim[1] == 0
        # 2019 sets it; 2020 carries it forward.
        assert by_claim[2] == 1
        assert by_claim[3] == 1

    @pytest.mark.parametrize("flag", ["imv", "rrt", "ecmo"])
    def test_provider_never_capable_stays_0(self, spark, flag):
        rows = [
            _cap_row(1, 100, 20180115, flag, False),
            _cap_row(2, 100, 20190201, flag, False),
        ]
        df = _run_ever_capability_pipeline(spark, rows, flag)
        cap_col = "provider" + flag[0].upper() + flag[1:] + "EverCapability"
        for r in df.collect():
            assert r[cap_col] == 0

    def test_capability_independent_per_provider(self, spark):
        # Provider 100 capable in 2018; provider 200 never capable.
        rows = [
            _cap_row(1, 100, 20180115, "imv", True),
            _cap_row(2, 100, 20190201, "imv", False),
            _cap_row(3, 200, 20180115, "imv", False),
            _cap_row(4, 200, 20190201, "imv", False),
        ]
        df = _run_ever_capability_pipeline(spark, rows, "imv")
        by_claim = {r["CLAIMNO"]: r["providerImvEverCapability"] for r in df.collect()}
        assert by_claim[1] == 1 and by_claim[2] == 1
        assert by_claim[3] == 0 and by_claim[4] == 0

    def test_multiple_rows_same_year_all_carry_flag(self, spark):
        # Two claims share the first capable year; both, plus a later year, are flagged.
        rows = [
            _cap_row(1, 100, 20180115, "imv", False),
            _cap_row(2, 100, 20180310, "imv", True),
            _cap_row(3, 100, 20190201, "imv", False),
        ]
        df = _run_ever_capability_pipeline(spark, rows, "imv")
        caps = [r["providerImvEverCapability"] for r in df.collect()]
        assert caps == [1, 1, 1]

    def test_input_flag_column_preserved(self, spark):
        df = _run_ever_capability_pipeline(spark, [_cap_row(1, 100, 20200115, "imv", True)], "imv")
        assert "imv" in df.columns
        assert "providerImvEverCapability" in df.columns
        row = df.collect()[0]
        assert row["imv"] == 1
        assert row["providerImvEverCapability"] == 1


# ============================================================
# End-to-end pipeline helper for stroke-volume / treatment functions.
#
# Builds real ipBase rows and runs the full upstream pipeline that the
# add_provider*Vol / Mean / Capability functions in cms.stays depend on:
#
#   ipBase rows (ADMSN_DT, THRU_DT, PRNCPAL_DGNS_CD, ICD_PRCDR_CD1)
#     -> add_admission_date_info("ip")    (ADMSN_DT_DAY)
#     -> add_through_date_info             (THRU_DT_YEAR, THRU_DT_DAY)
#     -> add_dgnsCodeAll                   (dgnsCodeAll array)
#     -> add_prcdrCodeAll                  (prcdrCodeAll array)
#     -> add_ishStroke / add_ichStroke / add_tiaStroke
#     -> add_anyStroke                     (OR of the three stroke flags)
#     -> add_tpa(inpatient=...)            (tpa from DRG/DGNS/PRCDR codes)
#     -> add_evt (inpatient only)          (evt from DRG/PRCDR codes)
#     -> add_los                           (THRU_DT_DAY - ADMSN_DT_DAY + 1)
# ============================================================

# Codes that trigger each per-claim flag the stays functions consume.
_ISH_STROKE_DGNS_CODE = "I639"   # add_ishStrokeDgns matches /^I63\d*/
_ICH_STROKE_CODE = "I619"        # add_ichStroke, a stroke that is not ischemic
_TPA_PRCDR_CODE = "3E03317"      # add_tpaPrcdr
_EVT_PRCDR_CODE = "03CG3ZZ"      # add_evtPrcdr


def _stroke_row(claimno, orgnpinm, admsn_dt, thru_dt, *,
                dsysrtky=None, dgns=None, prcdr=None, provider="P1"):
    """Build a single ipBase row with the fields the stroke/treatment
    pipelines read. Anything else in the schema will be padded with NULL."""
    return {
        "DSYSRTKY": dsysrtky if dsysrtky is not None else claimno,
        "CLAIMNO": claimno,
        "ORGNPINM": orgnpinm,
        "PROVIDER": provider,
        "ADMSN_DT": admsn_dt,
        "THRU_DT": thru_dt,
        "PRNCPAL_DGNS_CD": dgns,
        "ICD_PRCDR_CD1": prcdr,
    }


def _run_stroke_pipeline(spark, rows, inpatient=True):
    from cms.utilities import add_through_date_info
    from cms.base import (
        add_admission_date_info,
        add_dgnsCodeAll, add_prcdrCodeAll,
        add_ishStroke, add_ichStroke, add_tiaStroke,
        add_anyStroke, add_tpa, add_evt, add_los,
    )
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_admission_date_info(df, "ip")
    df = add_through_date_info(df)
    df = add_dgnsCodeAll(df)
    df = add_prcdrCodeAll(df)
    df = add_ishStroke(df, inpatient=inpatient)
    df = add_ichStroke(df)
    df = add_tiaStroke(df)
    df = add_anyStroke(df)
    df = add_tpa(df, inpatient=inpatient)
    if inpatient:
        df = add_evt(df)
    df = add_los(df)
    return df


# ============================================================
# Tests for add_providerAnnualVolumeGroup
# ============================================================

def _volume_df(spark, rows):
    """rows: list of (CLAIMNO, ORGNPINM, THRU_DT_YEAR, providerEvtAnnualVolume). CLAIMNO is only a row id."""
    return spark.createDataFrame(rows, "CLAIMNO int, ORGNPINM int, THRU_DT_YEAR int, providerEvtAnnualVolume long")


def _volume_groups(spark, rows):
    from cms.stays import add_providerAnnualVolumeGroup
    return {r["CLAIMNO"]: r["providerEvtAnnualVolumeGroup"]
            for r in add_providerAnnualVolumeGroup(_volume_df(spark, rows), col="evt").collect()}


class TestAddProviderAnnualVolumeGroup:

    def test_terciles_rank_hospitals_not_stays(self, spark):
        # 2020: hospitals 100..103 with volume 0, 1, 2, 3; hospital 103 has 5 stays and still counts once
        rows = [(1, 100, 2020, 0), (2, 101, 2020, 1), (3, 102, 2020, 2)] + [(10 + i, 103, 2020, 3) for i in range(5)]
        groups = _volume_groups(spark, rows)
        assert (groups[1], groups[2], groups[3]) == (0, 1, 2)
        assert all(groups[10 + i] == 3 for i in range(5))

    def test_ties_share_a_group(self, spark):
        groups = _volume_groups(spark, [(1, 100, 2020, 1), (2, 101, 2020, 1), (3, 102, 2020, 1), (4, 103, 2020, 5)])
        assert groups == {1: 1, 2: 1, 3: 1, 4: 3}

    def test_years_are_cut_separately(self, spark):
        # volume 2 is the top of 2020 (1, 2) but the bottom of 2021 (2, 6, 9)
        groups = _volume_groups(spark, [(1, 100, 2020, 1), (2, 101, 2020, 2),
                                        (3, 100, 2021, 2), (4, 101, 2021, 6), (5, 102, 2021, 9)])
        assert groups[2] == 3 and groups[3] == 1

    def test_null_volume_and_all_zero_year(self, spark):
        groups = _volume_groups(spark, [(1, 100, 2020, None), (2, 101, 2020, 4), (3, 100, 2021, 0), (4, 101, 2021, 0)])
        assert groups[1] is None
        assert groups[3] == 0 and groups[4] == 0

    def test_name_follows_col_and_rows_and_order_kept(self, spark):
        from cms.stays import add_providerAnnualVolumeGroup
        df = _volume_df(spark, [(1, 100, 2020, 0), (2, 101, 2020, 3), (3, 101, 2020, 3)])
        out = add_providerAnnualVolumeGroup(df, col="evt")
        assert out.columns == df.columns + ["providerEvtAnnualVolumeGroup"]
        assert out.count() == 3

    def test_missing_volume_raises(self, spark):
        from cms.stays import add_providerAnnualVolumeGroup
        with pytest.raises(ValueError):
            add_providerAnnualVolumeGroup(_volume_df(spark, [(1, 100, 2020, 1)]), col="anyStroke")


# ============================================================
# End-to-end tests for stroke annual volume via add_providerAnnualVolume
# (col="anyStroke" / col="ishStroke")
# ============================================================

class TestAddProviderStrokeAnnualVolume:

    def test_anyStroke_sums_per_provider_year(self, spark):
        from cms.stays import add_providerAnnualVolume
        # 3 ish-stroke + 1 intracerebral hemorrhage claims for provider 100/2020; the 5th claim is no stroke.
        rows = [
            _stroke_row(1, 100, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(3, 100, 20200305, 20200310, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(4, 100, 20200410, 20200412, dgns=_ICH_STROKE_CODE),
            _stroke_row(5, 100, 20200515, 20200520, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows)
        df = add_providerAnnualVolume(df, col="anyStroke")
        by_claim = {r["CLAIMNO"]: r["providerAnyStrokeAnnualVolume"] for r in df.collect()}
        assert all(v == 4 for v in by_claim.values())

    def test_partition_independent_per_year_and_provider(self, spark):
        from cms.stays import add_providerAnnualVolume
        # 100/2020 -> 2 strokes; 100/2021 -> 1; 200/2020 -> 3.
        rows = [
            _stroke_row(1, 100, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(3, 100, 20200410, 20200412, dgns="I10"),
            _stroke_row(4, 100, 20210110, 20210115, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(5, 200, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(6, 200, 20200201, 20200205, dgns=_ICH_STROKE_CODE),
            _stroke_row(7, 200, 20200305, 20200310, dgns=_ISH_STROKE_DGNS_CODE),
        ]
        df = _run_stroke_pipeline(spark, rows)
        df = add_providerAnnualVolume(df, col="anyStroke")
        by_claim = {r["CLAIMNO"]: r["providerAnyStrokeAnnualVolume"] for r in df.collect()}
        for cn in (1, 2, 3):
            assert by_claim[cn] == 2
        assert by_claim[4] == 1
        for cn in (5, 6, 7):
            assert by_claim[cn] == 3

    def test_ish_stroke_only_counts_ischemic(self, spark):
        from cms.stays import add_providerAnnualVolume
        # col="ishStroke" sums ishStroke, so only ish-stroke rows count.
        rows = [
            _stroke_row(1, 100, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(3, 100, 20200410, 20200412, dgns=_ICH_STROKE_CODE),  # hemorrhagic, not ish
        ]
        df = _run_stroke_pipeline(spark, rows)
        df = add_providerAnnualVolume(df, col="ishStroke")
        for r in df.collect():
            assert r["providerIshStrokeAnnualVolume"] == 2

    def test_no_strokes_returns_zero(self, spark):
        from cms.stays import add_providerAnnualVolume
        rows = [_stroke_row(i, 100, 20200115, 20200120, dgns="I10") for i in range(1, 4)]
        df = _run_stroke_pipeline(spark, rows)
        df = add_providerAnnualVolume(df, col="anyStroke")
        for r in df.collect():
            assert r["anyStroke"] == 0
            assert r["providerAnyStrokeAnnualVolume"] == 0

    def test_value_broadcast_to_every_row(self, spark):
        from cms.stays import add_providerAnnualVolume
        # Window-sum: the volume attaches to every row in the partition,
        # including non-stroke claims.
        rows = [
            _stroke_row(1, 100, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns="I10"),
            _stroke_row(3, 100, 20200305, 20200310, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows)
        df = add_providerAnnualVolume(df, col="anyStroke")
        for r in df.collect():
            assert r["providerAnyStrokeAnnualVolume"] == 1


# ============================================================
# Tests for add_providerAnnualDischarges / add_providerAnnualAdmissions -- a plain row
# count per ORGNPINM x THRU_DT_YEAR / ADMSN_DT_YEAR (staysDF is one row per stay post
# get_unique_stays, so the count is the number of stays).
# ============================================================

def _stays_df(spark, rows):
    """rows: list of (CLAIMNO, ORGNPINM, THRU_DT_YEAR). CLAIMNO is only a row id."""
    schema = StructType([
        StructField("CLAIMNO", IntegerType()),
        StructField("ORGNPINM", IntegerType()),
        StructField("THRU_DT_YEAR", IntegerType()),
    ])
    return spark.createDataFrame(rows, schema=schema)


class TestAddProviderAnnualDischarges:

    def test_column_added_named_by_convention(self, spark):
        from cms.stays import add_providerAnnualDischarges
        df = add_providerAnnualDischarges(_stays_df(spark, [(1, 100, 2020)]))
        assert "providerAnnualDischarges" in df.columns

    def test_counts_stays_per_provider_year(self, spark):
        from cms.stays import add_providerAnnualDischarges
        rows = [(1, 100, 2020), (2, 100, 2020), (3, 100, 2020)]
        df = add_providerAnnualDischarges(_stays_df(spark, rows))
        for r in df.collect():
            assert r["providerAnnualDischarges"] == 3

    def test_partition_independent_per_provider_and_year(self, spark):
        from cms.stays import add_providerAnnualDischarges
        # 100/2020 -> 2 stays; 100/2021 -> 1; 200/2020 -> 3.
        rows = [
            (1, 100, 2020), (2, 100, 2020),
            (3, 100, 2021),
            (4, 200, 2020), (5, 200, 2020), (6, 200, 2020),
        ]
        df = add_providerAnnualDischarges(_stays_df(spark, rows))
        by_claim = {r["CLAIMNO"]: r["providerAnnualDischarges"] for r in df.collect()}
        assert by_claim[1] == 2 and by_claim[2] == 2
        assert by_claim[3] == 1
        assert by_claim[4] == 3 and by_claim[5] == 3 and by_claim[6] == 3

    def test_single_stay_counts_one(self, spark):
        from cms.stays import add_providerAnnualDischarges
        df = add_providerAnnualDischarges(_stays_df(spark, [(1, 100, 2020)]))
        assert df.collect()[0]["providerAnnualDischarges"] == 1

    def test_value_broadcast_to_every_row_in_partition(self, spark):
        from cms.stays import add_providerAnnualDischarges
        # Window count attaches to every row in the partition, not just one.
        rows = [(1, 100, 2020), (2, 100, 2020), (3, 100, 2020), (4, 100, 2020)]
        df = add_providerAnnualDischarges(_stays_df(spark, rows))
        assert [r["providerAnnualDischarges"] for r in df.collect()] == [4, 4, 4, 4]

    def test_counts_by_discharge_year(self, spark):
        # 100/2020 -> claim 2; 100/2021 -> claims 1, 3; 200/2020 -> claim 4
        from cms.stays import add_providerAnnualDischarges
        df = add_providerAnnualDischarges(_stays_years_df(spark, _NEW_YEAR_ROWS))
        assert {r["CLAIMNO"]: r["providerAnnualDischarges"] for r in df.collect()} == {1: 2, 2: 1, 3: 2, 4: 1}


def _stays_years_df(spark, rows):
    """rows: list of (CLAIMNO, ORGNPINM, ADMSN_DT_YEAR, THRU_DT_YEAR). CLAIMNO is only a row id."""
    schema = StructType([
        StructField("CLAIMNO", IntegerType()),
        StructField("ORGNPINM", IntegerType()),
        StructField("ADMSN_DT_YEAR", IntegerType()),
        StructField("THRU_DT_YEAR", IntegerType()),
    ])
    return spark.createDataFrame(rows, schema=schema)


# claim 1 crosses New Year: admitted 2020, discharged 2021
_NEW_YEAR_ROWS = [(1, 100, 2020, 2021), (2, 100, 2020, 2020), (3, 100, 2021, 2021), (4, 200, 2020, 2020)]


class TestAddProviderAnnualAdmissions:

    def test_column_added_named_by_convention(self, spark):
        from cms.stays import add_providerAnnualAdmissions
        df = add_providerAnnualAdmissions(_stays_years_df(spark, _NEW_YEAR_ROWS))
        assert "providerAnnualAdmissions" in df.columns

    def test_counts_by_admission_year(self, spark):
        # 100/2020 -> claims 1, 2; 100/2021 -> claim 3; 200/2020 -> claim 4
        from cms.stays import add_providerAnnualAdmissions
        df = add_providerAnnualAdmissions(_stays_years_df(spark, _NEW_YEAR_ROWS))
        assert {r["CLAIMNO"]: r["providerAnnualAdmissions"] for r in df.collect()} == {1: 2, 2: 2, 3: 1, 4: 1}


# ============================================================
# Tests for add_provider_thruDestination_info
# ============================================================

def _thru_destination_df(spark, rows):
    """rows: list of (CLAIMNO, ORGNPINM, THRU_DT_YEAR, thruDestination). CLAIMNO is only a row id."""
    schema = StructType([
        StructField("CLAIMNO", IntegerType()),
        StructField("ORGNPINM", IntegerType()),
        StructField("THRU_DT_YEAR", IntegerType()),
        StructField("thruDestination", StringType()),
    ])
    return spark.createDataFrame(rows, schema=schema)


_THRU_DESTINATION_NAMES = ("Hosp", "IpRehab", "Snf", "IpLtc", "IpOther", "Home", "Died")


class TestAddProviderThruDestinationInfo:

    def test_adds_a_vol_and_a_mean_per_destination(self, spark):
        from cms.stays import add_provider_thruDestination_info
        df = _thru_destination_df(spark, [(1, 100, 2020, "home")])
        added = set(add_provider_thruDestination_info(df).columns) - set(df.columns)
        assert added == {f"providerThruDestination{n}{s}" for n in _THRU_DESTINATION_NAMES for s in ("Vol", "Mean")}

    def test_shares_over_known_destinations(self, spark):
        # hospital 100 in 2020: home x2, snf, ipRehab, died and one censored (null) -> 5 known discharges
        from cms.stays import add_provider_thruDestination_info
        df = _thru_destination_df(spark, [(1, 100, 2020, "home"), (2, 100, 2020, "home"), (3, 100, 2020, "snf"),
                                          (4, 100, 2020, "ipRehab"), (5, 100, 2020, "died"), (6, 100, 2020, None)])
        for r in add_provider_thruDestination_info(df).collect():
            assert r["providerThruDestinationHomeVol"] == 2
            assert r["providerThruDestinationHomeMean"] == pytest.approx(0.4)
            for n in ("Snf", "IpRehab", "Died"):
                assert r[f"providerThruDestination{n}Vol"] == 1
                assert r[f"providerThruDestination{n}Mean"] == pytest.approx(0.2)
            for n in ("Hosp", "IpLtc", "IpOther"):
                assert r[f"providerThruDestination{n}Vol"] == 0
                assert r[f"providerThruDestination{n}Mean"] == pytest.approx(0.0)
            assert sum(r[f"providerThruDestination{n}Mean"] for n in _THRU_DESTINATION_NAMES) == pytest.approx(1.0)

    def test_per_hospital_and_discharge_year(self, spark):
        # 100/2020: hosp, home -> 0.5 hospice; 100/2021: ipLtc -> 1.0 ltc; 200/2020: ipOther -> 1.0 other inpatient
        from cms.stays import add_provider_thruDestination_info
        df = _thru_destination_df(spark, [(1, 100, 2020, "hosp"), (2, 100, 2020, "home"),
                                          (3, 100, 2021, "ipLtc"), (4, 200, 2020, "ipOther")])
        rows = {r["CLAIMNO"]: r for r in add_provider_thruDestination_info(df).collect()}
        assert rows[1]["providerThruDestinationHospMean"] == pytest.approx(0.5)
        assert rows[2]["providerThruDestinationHospMean"] == pytest.approx(0.5)
        assert rows[3]["providerThruDestinationIpLtcMean"] == pytest.approx(1.0)
        assert rows[3]["providerThruDestinationHospMean"] == pytest.approx(0.0)
        assert rows[4]["providerThruDestinationIpOtherMean"] == pytest.approx(1.0)

    def test_only_censored_discharges_are_null(self, spark):
        from cms.stays import add_provider_thruDestination_info
        df = _thru_destination_df(spark, [(1, 100, 2020, None), (2, 100, 2020, None)])
        for r in add_provider_thruDestination_info(df).collect():
            for n in _THRU_DESTINATION_NAMES:
                assert r[f"providerThruDestination{n}Mean"] is None


# ============================================================
# Tests for add_providerLosMeanExclIpOther / add_providerLosMeanExclIpOtherAndDied
# ============================================================

def _los_destination_df(spark, rows):
    """rows: list of (CLAIMNO, ORGNPINM, THRU_DT_YEAR, los, thruDestination). CLAIMNO is only a row id."""
    return spark.createDataFrame(rows, "CLAIMNO int, ORGNPINM int, THRU_DT_YEAR int, los int, thruDestination string")


def _with_los_means(df):
    from cms.stays import add_providerLosMeanExclIpOther, add_providerLosMeanExclIpOtherAndDied
    return add_providerLosMeanExclIpOtherAndDied(add_providerLosMeanExclIpOther(df))


class TestAddProviderLosMean:

    def test_excludes_ip_other_censored_and_died(self, spark):
        # hospital 100/2020: home 2, snf 4, ipOther 10, died 6, censored 3 -> (2+4+6)/3 and survivors (2+4)/2,
        # on every row, the excluded ones included
        df = _los_destination_df(spark, [(1, 100, 2020, 2, "home"), (2, 100, 2020, 4, "snf"), (3, 100, 2020, 10, "ipOther"),
                                         (4, 100, 2020, 6, "died"), (5, 100, 2020, 3, None)])
        rows = _with_los_means(df).collect()
        assert len(rows) == 5
        for r in rows:
            assert r["providerLosMeanExclIpOther"] == pytest.approx(4.0)
            assert r["providerLosMeanExclIpOtherAndDied"] == pytest.approx(3.0)

    def test_per_hospital_and_discharge_year(self, spark):
        df = _los_destination_df(spark, [(1, 100, 2020, 2, "home"), (2, 100, 2021, 8, "ipRehab"), (3, 200, 2020, 5, "hosp")])
        by = {r["CLAIMNO"]: r["providerLosMeanExclIpOther"] for r in _with_los_means(df).collect()}
        assert by == {1: pytest.approx(2.0), 2: pytest.approx(8.0), 3: pytest.approx(5.0)}

    def test_no_kept_stay_is_null(self, spark):
        # 100/2020 has only a transfer out and a censored discharge; 200/2020 only a death (null for survivors only)
        df = _los_destination_df(spark, [(1, 100, 2020, 2, "ipOther"), (2, 100, 2020, 3, None), (3, 200, 2020, 4, "died")])
        by = {r["CLAIMNO"]: r for r in _with_los_means(df).collect()}
        assert by[1]["providerLosMeanExclIpOther"] is None and by[2]["providerLosMeanExclIpOtherAndDied"] is None
        assert by[3]["providerLosMeanExclIpOther"] == pytest.approx(4.0)
        assert by[3]["providerLosMeanExclIpOtherAndDied"] is None

    def test_one_value_per_hospital_year(self, spark):
        df = _los_destination_df(spark, [(1, 100, 2020, 2, "home"), (2, 100, 2020, 9, "ipOther"), (3, 100, 2020, 7, None),
                                         (4, 100, 2021, 1, "home")])
        out = _with_los_means(df)
        for c in ("providerLosMeanExclIpOther", "providerLosMeanExclIpOtherAndDied"):
            assert out.select("ORGNPINM", "THRU_DT_YEAR", c).distinct().count() == 2


# ============================================================
# End-to-end tests for add_provider_stroke_treatment_info
# ============================================================

class TestAddProviderStrokeTreatmentInfo:

    def test_inpatient_adds_all_four_columns(self, spark):
        from cms.stays import add_provider_stroke_treatment_info
        rows = [
            _stroke_row(1, 100, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(2, 100, 20200201, 20200205,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_EVT_PRCDR_CODE),
            _stroke_row(3, 100, 20200305, 20200310,
                        dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(4, 100, 20200410, 20200412, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows, inpatient=True)
        df = add_provider_stroke_treatment_info(df, inpatient=True)
        for col in ("providerTpaMean", "providerTpaVol", "providerEvtMean", "providerEvtVol"):
            assert col in df.columns
        rows_out = df.collect()
        # 1 of 4 claims has tpa=1, 1 of 4 has evt=1.
        for r in rows_out:
            assert r["providerTpaVol"] == 1
            assert r["providerEvtVol"] == 1
            assert r["providerTpaMean"] == pytest.approx(0.25)
            assert r["providerEvtMean"] == pytest.approx(0.25)

    def test_outpatient_does_not_add_evt_columns(self, spark):
        from cms.stays import add_provider_stroke_treatment_info
        rows = [
            _stroke_row(1, 100, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns="I10"),
        ]
        # inpatient=False: add_tpa needs only the procedure code, add_evt is skipped.
        df = _run_stroke_pipeline(spark, rows, inpatient=False)
        df = add_provider_stroke_treatment_info(df, inpatient=False)
        assert "providerTpaMean" in df.columns
        assert "providerTpaVol" in df.columns
        assert "providerEvtMean" not in df.columns
        assert "providerEvtVol" not in df.columns
        for r in df.collect():
            assert r["providerTpaVol"] == 1
            assert r["providerTpaMean"] == pytest.approx(0.5)

    def test_partition_independent_per_provider_year(self, spark):
        from cms.stays import add_provider_stroke_treatment_info
        # 100/2020 -> 2 tpa; 100/2021 -> 0 tpa; 200/2020 -> 1 tpa.
        rows = [
            _stroke_row(1, 100, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(2, 100, 20200201, 20200205,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(3, 100, 20210110, 20210115, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(4, 200, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(5, 200, 20200201, 20200205, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows, inpatient=True)
        df = add_provider_stroke_treatment_info(df, inpatient=True)
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        for cn in (1, 2):
            assert by_claim[cn]["providerTpaVol"] == 2
            assert by_claim[cn]["providerTpaMean"] == pytest.approx(1.0)
        assert by_claim[3]["providerTpaVol"] == 0
        assert by_claim[3]["providerTpaMean"] == pytest.approx(0.0)
        for cn in (4, 5):
            assert by_claim[cn]["providerTpaVol"] == 1
            assert by_claim[cn]["providerTpaMean"] == pytest.approx(0.5)


# ============================================================
# End-to-end tests for add_provider_stroke_info
# ============================================================

class TestAddProviderStrokeInfo:

    def test_inpatient_adds_treatment_and_volume_columns(self, spark):
        from cms.stays import add_provider_stroke_info
        rows = [
            _stroke_row(1, 100, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(2, 100, 20200201, 20200205,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_EVT_PRCDR_CODE),
            _stroke_row(3, 100, 20200305, 20200310, dgns=_ICH_STROKE_CODE),
            _stroke_row(4, 100, 20200410, 20200412, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows, inpatient=True)
        df = add_provider_stroke_info(df, inpatient=True, stroke="anyStroke")
        for col in ("providerTpaMean", "providerTpaVol",
                    "providerEvtMean", "providerEvtVol",
                    "providerAnyStrokeAnnualVolume"):
            assert col in df.columns
        row = df.collect()[0]
        # 3 strokes (claims 1,2,3) across 4 claims in 100/2020.
        assert row["providerAnyStrokeAnnualVolume"] == 3
        assert row["providerTpaVol"] == 1
        assert row["providerEvtVol"] == 1

    def test_outpatient_skips_evt_columns(self, spark):
        from cms.stays import add_provider_stroke_info
        rows = [
            _stroke_row(1, 100, 20200115, 20200120,
                        dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns="I10"),
        ]
        df = _run_stroke_pipeline(spark, rows, inpatient=False)
        df = add_provider_stroke_info(df, inpatient=False, stroke="anyStroke")
        assert "providerTpaMean" in df.columns
        assert "providerTpaVol" in df.columns
        assert "providerAnyStrokeAnnualVolume" in df.columns
        assert "providerEvtMean" not in df.columns
        assert "providerEvtVol" not in df.columns

    def test_custom_stroke_column_used_for_volume(self, spark):
        from cms.stays import add_provider_stroke_info
        rows = [
            _stroke_row(1, 100, 20200115, 20200120, dgns=_ISH_STROKE_DGNS_CODE),
            _stroke_row(2, 100, 20200201, 20200205, dgns=_ICH_STROKE_CODE),
        ]
        df = _run_stroke_pipeline(spark, rows, inpatient=True)
        df = add_provider_stroke_info(df, inpatient=True, stroke="ishStroke")
        for r in df.collect():
            # Only the ish-stroke claim is counted (custom stroke column).
            assert r["providerIshStrokeAnnualVolume"] == 1


# ============================================================
# End-to-end tests for add_provider_septic_shock_info (thin wrapper)
# ============================================================

class TestAddProviderSepticShockInfo:

    def test_adds_provider_septic_shock_vol(self, spark):
        # Same pipeline as TestAddProviderSepticShockAnnualVolume but invokes the wrapper.
        from cms.stays import add_provider_septic_shock_info
        rows = [
            _row(1, 100, 20200115, True),
            _row(2, 100, 20200120, True),
            _row(3, 100, 20200201, False),
            _row(4, 200, 20200115, False),
        ]
        from cms.utilities import add_through_date_info
        from cms.base import add_dgnsCodeAll, add_septicShock
        df = make_real_claim_df(spark, "ipBase", rows)
        df = add_through_date_info(df)
        df = add_dgnsCodeAll(df)
        df = add_septicShock(df)
        df = add_provider_septic_shock_info(df)
        assert "providerSepticShockAnnualVolume" in df.columns
        by_claim = {r["CLAIMNO"]: r["providerSepticShockAnnualVolume"] for r in df.collect()}
        for cn in (1, 2, 3):
            assert by_claim[cn] == 2
        assert by_claim[4] == 0


# ============================================================
# End-to-end tests for add_provider_capability_and_volume_info (thin wrapper)
# ============================================================

class TestAddProviderCapabilityAndVolumeInfo:

    def test_adds_all_three_columns_with_correct_values(self, spark):
        # Provider 100 is capable in 2019 but not 2020; provider 200 is never capable.
        # This separates the three columns: AnnualCapability is per-year, EverCapability
        # propagates forward, AnnualVolume is the per-year count.
        from cms.stays import add_provider_capability_and_volume_info
        rows = [
            _cap_row(1, 100, 20190115, "imv", True),
            _cap_row(2, 100, 20200115, "imv", False),
            _cap_row(3, 200, 20190115, "imv", False),
        ]
        df = _run_capability_pipeline(
            spark, rows, "imv", capability_fn=add_provider_capability_and_volume_info
        )
        for col in ("providerImvAnnualCapability",
                    "providerImvEverCapability",
                    "providerImvAnnualVolume"):
            assert col in df.columns
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        # provider 100, 2019: capable this year, ever capable, one EVT
        assert by_claim[1]["providerImvAnnualCapability"] == 1
        assert by_claim[1]["providerImvEverCapability"] == 1
        assert by_claim[1]["providerImvAnnualVolume"] == 1
        # provider 100, 2020: not capable this year, but ever capable carries forward
        assert by_claim[2]["providerImvAnnualCapability"] == 0
        assert by_claim[2]["providerImvEverCapability"] == 1
        assert by_claim[2]["providerImvAnnualVolume"] == 0
        # provider 200: never capable
        assert by_claim[3]["providerImvAnnualCapability"] == 0
        assert by_claim[3]["providerImvEverCapability"] == 0
        assert by_claim[3]["providerImvAnnualVolume"] == 0


# ============================================================
# End-to-end pipeline helper for add_provider_revenue_info:
# build opBase + opRevenue, summarize revenue, join with claims, and
# then compute provider-level ed/ct/mri means and volumes.
# ============================================================

def _run_provider_revenue_pipeline(spark, base_rows, rev_rows):
    """base_rows: list of opBase dicts (must specify DSYSRTKY, CLAIMNO,
    ORGNPINM, THRU_DT). rev_rows: list of opRevenue dicts (must specify
    DSYSRTKY, CLAIMNO, THRU_DT, REV_CNTR)."""
    from cms.utilities import add_through_date_info
    from cms.revenue import get_revenue_info
    from cms.claims import get_claims
    from cms.stays import add_provider_revenue_info
    baseDF = make_real_claim_df(spark, "opBase", base_rows)
    baseDF = add_through_date_info(baseDF)
    revDF = make_real_claim_df(spark, "opRevenue", rev_rows)
    summary = get_revenue_info(revDF, inClaim=True)
    claimsDF = get_claims(baseDF, summary)
    return add_provider_revenue_info(claimsDF)


def _base(claimno, orgnpinm, thru_dt, dsysrtky=None):
    return {
        "DSYSRTKY": dsysrtky if dsysrtky is not None else claimno,
        "CLAIMNO": claimno,
        "ORGNPINM": orgnpinm,
        "PROVIDER": "P1",
        "THRU_DT": thru_dt,
    }


def _rev(claimno, thru_dt, rev_cntr, dsysrtky=None):
    return {
        "DSYSRTKY": dsysrtky if dsysrtky is not None else claimno,
        "CLAIMNO": claimno,
        "THRU_DT": thru_dt,
        "REV_CNTR": rev_cntr,
    }


# ============================================================
# End-to-end tests for add_provider_revenue_info
# ============================================================

class TestAddProviderRevenueInfo:

    def test_adds_all_six_columns(self, spark):
        # One claim each with ed/ct/mri; the fourth has none.
        base_rows = [
            _base(1, 100, 20200115),
            _base(2, 100, 20200201),
            _base(3, 100, 20200305),
            _base(4, 100, 20200410),
        ]
        rev_rows = [
            _rev(1, 20200115, 455),   # ED (450-459)
            _rev(2, 20200201, 355),   # CT (350-359)
            _rev(3, 20200305, 612),   # MRI (610-619)
            _rev(4, 20200410, 100),   # unrelated
        ]
        df = _run_provider_revenue_pipeline(spark, base_rows, rev_rows)
        for col in ("providerEdMean", "providerEdVol",
                    "providerCtMean", "providerCtVol",
                    "providerMriMean", "providerMriVol"):
            assert col in df.columns
        for r in df.collect():
            assert r["providerEdVol"] == 1
            assert r["providerCtVol"] == 1
            assert r["providerMriVol"] == 1
            assert r["providerEdMean"] == pytest.approx(0.25)
            assert r["providerCtMean"] == pytest.approx(0.25)
            assert r["providerMriMean"] == pytest.approx(0.25)

    def test_partition_independent_per_provider_year(self, spark):
        # 100/2020 -> 2 ed of 3 claims; 200/2020 -> 0 ed of 2 claims; 100/2021 -> 1 ed of 1 claim.
        base_rows = [
            _base(1, 100, 20200115),
            _base(2, 100, 20200201),
            _base(3, 100, 20200305),
            _base(4, 200, 20200115),
            _base(5, 200, 20200201),
            _base(6, 100, 20210110),
        ]
        rev_rows = [
            _rev(1, 20200115, 450),  # ed
            _rev(2, 20200201, 451),  # ed
            _rev(3, 20200305, 100),  # neither
            _rev(4, 20200115, 100),
            _rev(5, 20200201, 100),
            _rev(6, 20210110, 459),  # ed
        ]
        df = _run_provider_revenue_pipeline(spark, base_rows, rev_rows)
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        for cn in (1, 2, 3):
            assert by_claim[cn]["providerEdVol"] == 2
            assert by_claim[cn]["providerEdMean"] == pytest.approx(2 / 3)
        for cn in (4, 5):
            assert by_claim[cn]["providerEdVol"] == 0
            assert by_claim[cn]["providerEdMean"] == pytest.approx(0.0)
        assert by_claim[6]["providerEdVol"] == 1
        assert by_claim[6]["providerEdMean"] == pytest.approx(1.0)

    def test_zero_volume_when_no_revenue_matches(self, spark):
        base_rows = [_base(1, 100, 20200115), _base(2, 100, 20200201)]
        rev_rows = [_rev(1, 20200115, 100), _rev(2, 20200201, 100)]
        df = _run_provider_revenue_pipeline(spark, base_rows, rev_rows)
        for r in df.collect():
            assert r["providerEdVol"] == 0
            assert r["providerCtVol"] == 0
            assert r["providerMriVol"] == 0


# ============================================================
# End-to-end pipeline helper for propagate_stay_info / get_unique_stays.
# Builds ipBase rows that share (DSYSRTKY, PROVIDER, ORGNPINM, ADMSN_DT_DAY)
# so multiple claims map to the same facility stay, then runs the full
# upstream pipeline needed by the columnsToPropagate list.
# ============================================================

def _stay_row(claimno, *, dsysrtky, orgnpinm, admsn_dt, thru_dt,
              provider="P1", dgns=None, prcdr=None):
    return {
        "DSYSRTKY": dsysrtky,
        "CLAIMNO": claimno,
        "PROVIDER": provider,
        "ORGNPINM": orgnpinm,
        "ADMSN_DT": admsn_dt,
        "THRU_DT": thru_dt,
        "PRNCPAL_DGNS_CD": dgns,
        "ICD_PRCDR_CD1": prcdr,
        "STUS_CD": None,
    }


def _run_ip_stay_pipeline(spark, rows):
    """Run all upstream functions whose columns appear in
    propagate_stay_info.columnsToPropagate (those that exist on ipBase)."""
    from cms.utilities import add_through_date_info
    from cms.base import (
        add_admission_date_info,
        add_dgnsCodeAll, add_prcdrCodeAll,
        add_ishStroke, add_tpa, add_evt, add_diedInVisit,
    )
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_admission_date_info(df, "ip")
    df = add_through_date_info(df)
    df = add_dgnsCodeAll(df)
    df = add_prcdrCodeAll(df)
    df = add_ishStroke(df, inpatient=True)
    df = add_tpa(df, inpatient=True)
    df = add_evt(df)
    df = add_diedInVisit(df)
    return df


# ============================================================
# End-to-end tests for propagate_stay_info
# ============================================================

class TestPropagateStayInfo:

    def test_two_claims_same_ip_stay_propagate_max(self, spark):
        # Two claims in the same stay (same DSYSRTKY/PROVIDER/ORGNPINM/ADMSN_DT_DAY).
        # Only the first carries a tPA procedure code; after propagation, both rows
        # should have tpa=1 / tpaPrcdr=1.
        from cms.stays import propagate_stay_info
        rows = [
            _stay_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns=_ISH_STROKE_DGNS_CODE, prcdr=_TPA_PRCDR_CODE),
            _stay_row(11, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200125, dgns=_ISH_STROKE_DGNS_CODE),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        df = propagate_stay_info(df, claimType="ip")
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        assert by_claim[10]["tpa"] == 1 and by_claim[11]["tpa"] == 1
        assert by_claim[10]["tpaPrcdr"] == 1 and by_claim[11]["tpaPrcdr"] == 1
        assert by_claim[10]["ishStroke"] == 1 and by_claim[11]["ishStroke"] == 1

    def test_different_admission_days_are_separate_stays(self, spark):
        # Different ADMSN_DT_DAY values -> different partitions; no propagation.
        from cms.stays import propagate_stay_info
        rows = [
            _stay_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, prcdr=_TPA_PRCDR_CODE,
                      dgns=_ISH_STROKE_DGNS_CODE),
            _stay_row(11, dsysrtky=1, orgnpinm=100, admsn_dt=20200201,
                      thru_dt=20200205, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        df = propagate_stay_info(df, claimType="ip")
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        assert by_claim[10]["tpa"] == 1
        assert by_claim[11]["tpa"] == 0

    def test_different_beneficiaries_are_separate_stays(self, spark):
        # Same admission day, same provider, but different DSYSRTKY -> no propagation.
        from cms.stays import propagate_stay_info
        rows = [
            _stay_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, prcdr=_TPA_PRCDR_CODE,
                      dgns=_ISH_STROKE_DGNS_CODE),
            _stay_row(11, dsysrtky=2, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        df = propagate_stay_info(df, claimType="ip")
        by_claim = {r["CLAIMNO"]: r for r in df.collect()}
        assert by_claim[10]["tpa"] == 1
        assert by_claim[11]["tpa"] == 0

    def test_op_partition_uses_thru_dt_day(self, spark):
        # For op claims, the stay partition is keyed by THRU_DT_DAY instead of
        # ADMSN_DT_DAY. Build minimal op-style rows (ipBase schema works because
        # we just need DSYSRTKY/PROVIDER/ORGNPINM/THRU_DT_DAY + one propagatable
        # column).
        from cms.stays import propagate_stay_info
        from cms.utilities import add_through_date_info
        from cms.base import add_dgnsCodeAll, add_prcdrCodeAll, add_tpa
        rows = [
            # Same DSYSRTKY/PROVIDER/ORGNPINM/THRU_DT_DAY -> same op stay.
            {"DSYSRTKY": 1, "CLAIMNO": 10, "PROVIDER": "P1", "ORGNPINM": 100,
             "THRU_DT": 20200115, "ICD_PRCDR_CD1": _TPA_PRCDR_CODE},
            {"DSYSRTKY": 1, "CLAIMNO": 11, "PROVIDER": "P1", "ORGNPINM": 100,
             "THRU_DT": 20200115},
        ]
        df = make_real_claim_df(spark, "opBase", rows)
        df = add_through_date_info(df)
        df = add_dgnsCodeAll(df)
        df = add_prcdrCodeAll(df)
        df = add_tpa(df, inpatient=False)  # op: only PRCDR-based tpa
        df = propagate_stay_info(df, claimType="op")
        by_claim = {r["CLAIMNO"]: r["tpa"] for r in df.collect()}
        assert by_claim[10] == 1 and by_claim[11] == 1


# ============================================================
# End-to-end tests for get_unique_stays
# ============================================================

class TestGetUniqueStays:

    def test_keeps_latest_thru_row_per_stay(self, spark):
        # Two claims in the same ip stay -> the one with the latest THRU_DT survives
        # (it represents the final billed portion of the stay). The smaller CLAIMNO
        # belongs to the earlier interim bill and is dropped.
        from cms.stays import get_unique_stays
        rows = [
            _stay_row(5, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, prcdr=_TPA_PRCDR_CODE,
                      dgns=_ISH_STROKE_DGNS_CODE),
            _stay_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                       thru_dt=20200125, dgns=_ISH_STROKE_DGNS_CODE),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        out = get_unique_stays(df, claimType="ip").collect()
        assert len(out) == 1
        assert out[0]["CLAIMNO"] == 10  # latest THRU_DT, not min(CLAIMNO)
        assert out[0]["THRU_DT"] == 20200125
        # Information was propagated before the dedup, so the surviving row
        # carries the tpa=1 from the dropped sibling claim.
        assert out[0]["tpa"] == 1

    def test_interim_billed_ip_stay_keeps_latest_discharge_across_years(self, spark):
        # Interim institutional billing: every interim claim repeats the original
        # ADMSN_DT and advances THRU_DT. CLAIMNO resets every year, so the 2021
        # final bill can carry a smaller CLAIMNO than the 2017 first bill.
        # Old rule (min CLAIMNO) would pick whichever claim happened to have the
        # smallest raw CLAIMNO across years; new rule picks the row with the
        # latest THRU_DT_DAY regardless of CLAIMNO, so the stay's surviving
        # discharge is genuinely the final discharge.
        from cms.stays import get_unique_stays
        rows = [
            # 2017 first interim bill: large CLAIMNO from late in 2017's sequence.
            _stay_row(9999, dsysrtky=1, orgnpinm=100, admsn_dt=20170315,
                      thru_dt=20170415, dgns="I10"),
            # 2021 final bill: small CLAIMNO from early in 2021's sequence.
            _stay_row(50, dsysrtky=1, orgnpinm=100, admsn_dt=20170315,
                      thru_dt=20210315, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        out = get_unique_stays(df, claimType="ip").collect()
        assert len(out) == 1
        # Latest THRU wins -- CLAIMNO=50 here -- so the old min(CLAIMNO) rule
        # would coincidentally agree on this row but for the wrong reason.
        # The discriminating assertions are on the dates: the surviving row
        # carries the 2021 final discharge, not the 2017 first one.
        assert out[0]["CLAIMNO"] == 50
        assert out[0]["THRU_DT"] == 20210315
        assert out[0]["THRU_DT_YEAR"] == 2021

    def test_max_thru_row_kept_even_when_its_claimno_is_larger(self, spark):
        # Discriminating test: under the old min(CLAIMNO) rule the 2017 row would
        # win (smaller CLAIMNO), under the new max(THRU_DT_DAY) rule the 2021
        # row wins. The two rules give different survivors here.
        from cms.stays import get_unique_stays
        rows = [
            _stay_row(50, dsysrtky=1, orgnpinm=100, admsn_dt=20170315,
                      thru_dt=20170415, dgns="I10"),
            _stay_row(9999, dsysrtky=1, orgnpinm=100, admsn_dt=20170315,
                      thru_dt=20210315, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        out = get_unique_stays(df, claimType="ip").collect()
        assert len(out) == 1
        assert out[0]["CLAIMNO"] == 9999
        assert out[0]["THRU_DT_YEAR"] == 2021

    def test_tiebreak_uses_min_claimno_when_thru_dt_day_ties(self, spark):
        # When two claims in a stay share THRU_DT_DAY (e.g. OP claims, where THRU
        # is the partition key), the desc(THRU_DT_DAY) clause produces a tie and
        # the asc(CLAIMNO) tiebreaker picks the smaller CLAIMNO. Both tied rows
        # share THRU_DT_YEAR so the choice is safe across years.
        from cms.stays import get_unique_stays
        rows = [
            _stay_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
            _stay_row(5, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        out = get_unique_stays(df, claimType="ip").collect()
        assert len(out) == 1
        assert out[0]["CLAIMNO"] == 5

    def test_distinct_stays_all_preserved(self, spark):
        from cms.stays import get_unique_stays
        rows = [
            _stay_row(1, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
            _stay_row(2, dsysrtky=2, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
            _stay_row(3, dsysrtky=3, orgnpinm=100, admsn_dt=20200201,
                      thru_dt=20200205, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        out = get_unique_stays(df, claimType="ip").collect()
        assert sorted(r["CLAIMNO"] for r in out) == [1, 2, 3]

    def test_drops_intermediate_helper_column(self, spark):
        from cms.stays import get_unique_stays
        rows = [
            _stay_row(1, dsysrtky=1, orgnpinm=100, admsn_dt=20200115,
                      thru_dt=20200120, dgns="I10"),
        ]
        df = _run_ip_stay_pipeline(spark, rows)
        result_df = get_unique_stays(df, claimType="ip")
        assert "stayRowNumber" not in result_df.columns


# ============================================================
# End-to-end tests for get_stays (op pipeline: base + revenue summary)
# ============================================================

class TestGetStays:

    def test_op_pipeline_joins_revenue_and_dedups(self, spark):
        from cms.utilities import add_through_date_info
        from cms.revenue import get_revenue_info
        from cms.stays import get_stays
        # Two op claims for the same beneficiary/provider on the same THRU_DT
        # are treated as the same op stay. For op stays THRU_DT_DAY is the
        # partition key so the desc(THRU_DT_DAY) clause ties; the asc(CLAIMNO)
        # tiebreaker keeps the smaller CLAIMNO after the propagate + dedup
        # inside get_stays.
        base_rows = [
            _base(10, 100, 20200115, dsysrtky=1),
            _base(5,  100, 20200115, dsysrtky=1),
            _base(7,  100, 20200201, dsysrtky=2),
        ]
        baseDF = make_real_claim_df(spark, "opBase", base_rows)
        baseDF = add_through_date_info(baseDF)
        rev_rows = [
            _rev(10, 20200115, 455, dsysrtky=1),  # ed in the larger-CLAIMNO sibling
            _rev(7,  20200201, 612, dsysrtky=2),  # mri on the standalone stay
        ]
        revDF = make_real_claim_df(spark, "opRevenue", rev_rows)
        summary = get_revenue_info(revDF, inClaim=True)
        out = get_stays(baseDF, summary, claimType="op").collect()
        by_claim = {r["CLAIMNO"]: r for r in out}
        # Only the min-CLAIMNO claim per stay survives.
        assert set(by_claim.keys()) == {5, 7}
        # ed was on CLAIMNO=10 originally; propagate_stay_info pulled it onto CLAIMNO=5.
        assert by_claim[5]["ed"] == 1
        assert by_claim[7]["mri"] == 1

    def test_revenue_columns_present(self, spark):
        from cms.utilities import add_through_date_info
        from cms.revenue import get_revenue_info
        from cms.stays import get_stays
        base_rows = [_base(1, 100, 20200115)]
        baseDF = add_through_date_info(make_real_claim_df(spark, "opBase", base_rows))
        rev_rows = [_rev(1, 20200115, 455)]
        revDF = make_real_claim_df(spark, "opRevenue", rev_rows)
        summary = get_revenue_info(revDF, inClaim=True)
        out_df = get_stays(baseDF, summary, claimType="op")
        for col in ("ed", "mri", "ct", "icu"):
            assert col in out_df.columns


# ============================================================
# End-to-end pipeline helper for first-stay functions.
# Builds ipBase rows with ADMSN_DT + THRU_DT and runs the date/los
# pipeline that add_onDayOfFirstStay, add_onDayOfFirstStaySum, and
# add_first_stay_info consume.
# ============================================================

def _admsn_row(claimno, *, dsysrtky, admsn_dt, thru_dt):
    return {
        "DSYSRTKY": dsysrtky,
        "CLAIMNO": claimno,
        "ADMSN_DT": admsn_dt,
        "THRU_DT": thru_dt,
    }


def _run_first_stay_pipeline(spark, rows):
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info, add_los
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_admission_date_info(df, "ip")
    df = add_through_date_info(df)
    df = add_los(df)
    return df


# ============================================================
# Tests for add_onDayOfFirstStay
# ============================================================

class TestAddOnDayOfFirstStay:

    def test_marks_earliest_admission_day_per_beneficiary(self, spark):
        from cms.stays import add_onDayOfFirstStay
        # Beneficiary 1: earliest admission is 2020-01-15.
        # Beneficiary 2: earliest admission is 2020-03-01.
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200120),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200401, thru_dt=20200405),
            _admsn_row(3, dsysrtky=2, admsn_dt=20200301, thru_dt=20200305),
            _admsn_row(4, dsysrtky=2, admsn_dt=20200601, thru_dt=20200605),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_onDayOfFirstStay(df)
        by_claim = {r["CLAIMNO"]: r["onDayOfFirstStay"] for r in df.collect()}
        assert by_claim == {1: 1, 2: 0, 3: 1, 4: 0}

    def test_ties_on_same_day_both_marked_1(self, spark):
        # Two stays for the same beneficiary that admit on the same earliest day.
        from cms.stays import add_onDayOfFirstStay
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200118),
            _admsn_row(3, dsysrtky=1, admsn_dt=20200301, thru_dt=20200305),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_onDayOfFirstStay(df)
        by_claim = {r["CLAIMNO"]: r["onDayOfFirstStay"] for r in df.collect()}
        assert by_claim == {1: 1, 2: 1, 3: 0}

    def test_single_stay_is_marked_1(self, spark):
        from cms.stays import add_onDayOfFirstStay
        rows = [_admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115)]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_onDayOfFirstStay(df).collect()
        assert df[0]["onDayOfFirstStay"] == 1


# ============================================================
# Tests for add_onDayOfFirstStaySum
# ============================================================

class TestAddOnDayOfFirstStaySum:

    def test_sums_per_beneficiary(self, spark):
        from cms.stays import add_onDayOfFirstStay, add_onDayOfFirstStaySum
        # Beneficiary 1: 2 stays admit on the same earliest day -> sum=2.
        # Beneficiary 2: 1 stay -> sum=1.
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200118),
            _admsn_row(3, dsysrtky=1, admsn_dt=20200301, thru_dt=20200305),
            _admsn_row(4, dsysrtky=2, admsn_dt=20200401, thru_dt=20200401),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_onDayOfFirstStay(df)
        df = add_onDayOfFirstStaySum(df)
        by_claim = {r["CLAIMNO"]: r["onDayOfFirstStaySum"] for r in df.collect()}
        # All beneficiary-1 rows see the same window sum.
        assert by_claim[1] == 2 and by_claim[2] == 2 and by_claim[3] == 2
        assert by_claim[4] == 1


# ============================================================
# Tests for add_first_stay_info
# ============================================================

class TestAddFirstStayInfo:

    def test_unambiguous_first_stay_flagged_1(self, spark):
        # Only one stay admits on the beneficiary's earliest day -> firstStay=1.
        from cms.stays import add_first_stay_info
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200120),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200301, thru_dt=20200305),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_first_stay_info(df)
        by_claim = {r["CLAIMNO"]: r["firstStay"] for r in df.collect()}
        assert by_claim == {1: 1, 2: 0}

    def test_tied_first_day_single_day_stay_resolves_to_1(self, spark):
        # When two stays admit on the same earliest day, the los=1 stay is
        # marked as firstStay=1 (under the rule that the patient was discharged
        # the same day and the second admission must therefore have come later).
        # Only one of the two tied stays has los=1, so singleDayStaySum==1.
        from cms.stays import add_first_stay_info
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),  # los=1
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200118),  # los=4
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_first_stay_info(df)
        by_claim = {r["CLAIMNO"]: r["firstStay"] for r in df.collect()}
        assert by_claim == {1: 1, 2: 0}

    def test_tied_first_day_no_single_day_stay_both_flagged_0(self, spark):
        # Both stays admit on the same earliest day, neither has los=1 -> ambiguous,
        # so firstStay falls through to .otherwise(0) for both.
        from cms.stays import add_first_stay_info
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200120),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200125),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_first_stay_info(df)
        for r in df.collect():
            assert r["firstStay"] == 0

    def test_tied_first_day_two_single_day_stays_both_flagged_0(self, spark):
        # Two los=1 stays on the same day -> singleDayStaySum==2, condition fails.
        from cms.stays import add_first_stay_info
        rows = [
            _admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),
        ]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_first_stay_info(df)
        for r in df.collect():
            assert r["firstStay"] == 0

    def test_columns_added(self, spark):
        from cms.stays import add_first_stay_info
        rows = [_admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115)]
        df = _run_first_stay_pipeline(spark, rows)
        df = add_first_stay_info(df)
        for col in ("onDayOfFirstStay", "onDayOfFirstStaySum",
                    "singleDayStay", "singleDayStaySum", "firstStay"):
            assert col in df.columns


# ============================================================
# Tests for add_column_prior and add_orgnpinm_column_prior_year
#
# Window setup: Window.partitionBy(who).orderBy(when). For each (who) the
# lag picks up the previous row's column value; the F.when(when-prior==1)
# guard nulls out same-year and >1-year gaps. A final max-over-(who,when)
# broadcasts the prior value to every row in the current-year partition.
# ============================================================

def _prior_schema():
    return StructType([
        StructField("ORGNPINM", IntegerType(), True),
        StructField("THRU_DT_YEAR", IntegerType(), True),
        StructField("providerSepticShockAnnualVolume", IntegerType(), True),
    ])


def _make_prior_df(spark, rows):
    """rows: list of (ORGNPINM, THRU_DT_YEAR, providerSepticShockAnnualVolume)."""
    data = [{"ORGNPINM": o, "THRU_DT_YEAR": y, "providerSepticShockAnnualVolume": v}
            for o, y, v in rows]
    return spark.createDataFrame(data, schema=_prior_schema())


class TestAddColumnPrior:

    def test_adds_named_prior_column(self, spark):
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2021, 10)])
        result = add_column_prior(df)
        assert "providerSepticShockAnnualVolumePrior" in result.columns
        assert "prior" not in result.columns  # scratch column is dropped before returning

    def test_contiguous_years_return_prior_value(self, spark):
        # 100/2020 has no predecessor -> null; 100/2021 -> 5; 100/2022 -> 10.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2021, 10), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df).collect()}
        assert out == {2020: None, 2021: 5, 2022: 10}

    def test_earliest_year_has_null_prior(self, spark):
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5)])
        out = add_column_prior(df).collect()
        assert out[0]["providerSepticShockAnnualVolumePrior"] is None

    def test_year_gap_nulls_prior(self, spark):
        # 100 reports 2020 and 2022 but not 2021; the 2022 row should have null,
        # not the 2020 value (when - prior == 2, not 1).
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df).collect()}
        assert out == {2020: None, 2022: None}

    def test_multiple_rows_same_year_broadcast_to_all(self, spark):
        # When the input has multiple rows per (provider, year) -- as it does
        # when staysDF carries a window-aggregated provider column -- every row
        # in the current year should see the same prior value.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [
            (100, 2020, 5), (100, 2020, 5),
            (100, 2021, 10), (100, 2021, 10), (100, 2021, 10),
        ])
        rows = add_column_prior(df).collect()
        priors_2020 = [r["providerSepticShockAnnualVolumePrior"] for r in rows if r["THRU_DT_YEAR"] == 2020]
        priors_2021 = [r["providerSepticShockAnnualVolumePrior"] for r in rows if r["THRU_DT_YEAR"] == 2021]
        assert priors_2020 == [None, None]
        assert priors_2021 == [5, 5, 5]

    def test_providers_are_independent(self, spark):
        # Two providers each with two contiguous years; lag must not bleed
        # across providers.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [
            (100, 2020, 5), (100, 2021, 10),
            (200, 2020, 50), (200, 2021, 100),
        ])
        out = {(r["ORGNPINM"], r["THRU_DT_YEAR"]): r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df).collect()}
        assert out == {
            (100, 2020): None, (100, 2021): 5,
            (200, 2020): None, (200, 2021): 50,
        }

    def test_custom_column_who_when(self, spark):
        from cms.stays import add_column_prior
        # Mirrors the transfers.py call: who=fromORGNPINM, when=fromTHRU_DT_YEAR.
        schema = StructType([
            StructField("fromORGNPINM", IntegerType(), True),
            StructField("fromTHRU_DT_YEAR", IntegerType(), True),
            StructField("nodeHhi", IntegerType(), True),
        ])
        df = spark.createDataFrame(
            [{"fromORGNPINM": 1, "fromTHRU_DT_YEAR": 2020, "nodeHhi": 50},
             {"fromORGNPINM": 1, "fromTHRU_DT_YEAR": 2021, "nodeHhi": 75}],
            schema=schema,
        )
        result = add_column_prior(df, column="nodeHhi",
                                  who="fromORGNPINM", when="fromTHRU_DT_YEAR")
        assert "nodeHhiPrior" in result.columns
        out = {r["fromTHRU_DT_YEAR"]: r["nodeHhiPrior"] for r in result.collect()}
        assert out == {2020: None, 2021: 50}

    def test_gapfill_zero_fills_year_gap_but_not_first_year(self, spark):
        # 100 reports 2020 and 2022 but not 2021. With gapFill=0 the 2022 prior
        # becomes 0 (2021 provably had no claims -> 0 volume), while the 2020 row
        # -- the provider's first observed year -- stays null (unobserved, not 0).
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df, gapFill=0).collect()}
        assert out == {2020: None, 2022: 0}

    def test_gapfill_none_preserves_null_on_gap(self, spark):
        # Passing gapFill=None explicitly matches the default: the gap stays null.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df, gapFill=None).collect()}
        assert out == {2020: None, 2022: None}

    def test_gapfill_zero_does_not_override_contiguous_real_value(self, spark):
        # gapFill must only affect >1-year gaps. With contiguous years present,
        # the real prior value still wins -- even when that real value is 0 and
        # could be confused with the fill, and even across a later gap.
        # 100: 2020 -> null (first year), 2021 -> 5, 2022 -> 0 (real 2021->2022
        # is contiguous, prior=0 because 2021's value is 0), then a gap to 2024
        # whose prior is the gapFill 0.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [
            (100, 2020, 5), (100, 2021, 0), (100, 2022, 9), (100, 2024, 7),
        ])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df, gapFill=0).collect()}
        assert out == {2020: None, 2021: 5, 2022: 0, 2024: 0}

    def test_gapfill_zero_broadcasts_to_all_rows_of_gap_year(self, spark):
        # When the gap year has multiple rows (the usual stays-grain shape), the
        # filled 0 must reach every row, not just the lag-firing one.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [
            (100, 2020, 5),
            (100, 2023, 15), (100, 2023, 15), (100, 2023, 15),
        ])
        priors_2023 = [r["providerSepticShockAnnualVolumePrior"]
                       for r in add_column_prior(df, gapFill=0).collect()
                       if r["THRU_DT_YEAR"] == 2023]
        assert priors_2023 == [0, 0, 0]

    def test_gapfill_zero_independent_per_provider(self, spark):
        # gapFill applies within each provider's own gap; providers don't bleed.
        from cms.stays import add_column_prior
        df = _make_prior_df(spark, [
            (100, 2020, 5), (100, 2022, 15),   # provider 100 has a gap
            (200, 2020, 50), (200, 2021, 100),  # provider 200 contiguous
        ])
        out = {(r["ORGNPINM"], r["THRU_DT_YEAR"]): r["providerSepticShockAnnualVolumePrior"]
               for r in add_column_prior(df, gapFill=0).collect()}
        assert out == {
            (100, 2020): None, (100, 2022): 0,
            (200, 2020): None, (200, 2021): 50,
        }


class TestAddOrgnpinmColumnPriorYear:

    def test_uses_orgnpinm_and_thru_dt_year(self, spark):
        # Delegates to add_column_prior with who=ORGNPINM, when=THRU_DT_YEAR.
        from cms.stays import add_orgnpinm_column_prior_year
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2021, 10), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_orgnpinm_column_prior_year(df).collect()}
        assert out == {2020: None, 2021: 5, 2022: 10}

    def test_custom_column_argument_renames_output(self, spark):
        from cms.stays import add_orgnpinm_column_prior_year
        schema = StructType([
            StructField("ORGNPINM", IntegerType(), True),
            StructField("THRU_DT_YEAR", IntegerType(), True),
            StructField("providerAnyStrokeAnnualVolume", IntegerType(), True),
        ])
        df = spark.createDataFrame(
            [{"ORGNPINM": 100, "THRU_DT_YEAR": 2020, "providerAnyStrokeAnnualVolume": 3},
             {"ORGNPINM": 100, "THRU_DT_YEAR": 2021, "providerAnyStrokeAnnualVolume": 7}],
            schema=schema,
        )
        result = add_orgnpinm_column_prior_year(df, column="providerAnyStrokeAnnualVolume")
        assert "providerAnyStrokeAnnualVolumePrior" in result.columns
        out = {r["THRU_DT_YEAR"]: r["providerAnyStrokeAnnualVolumePrior"] for r in result.collect()}
        assert out == {2020: None, 2021: 3}

    def test_gapfill_zero_on_stroke_vol_gap(self, spark):
        # providerAnyStrokeAnnualVolume is a count like providerSepticShockAnnualVolume: with gapFill=0
        # a >1-year gap records 0 (provider existed, no stroke claims that year),
        # the first observed year stays null.
        from cms.stays import add_orgnpinm_column_prior_year
        schema = StructType([
            StructField("ORGNPINM", IntegerType(), True),
            StructField("THRU_DT_YEAR", IntegerType(), True),
            StructField("providerAnyStrokeAnnualVolume", IntegerType(), True),
        ])
        df = spark.createDataFrame(
            [{"ORGNPINM": 100, "THRU_DT_YEAR": 2020, "providerAnyStrokeAnnualVolume": 3},
             {"ORGNPINM": 100, "THRU_DT_YEAR": 2022, "providerAnyStrokeAnnualVolume": 7}],
            schema=schema,
        )
        out = {r["THRU_DT_YEAR"]: r["providerAnyStrokeAnnualVolumePrior"]
               for r in add_orgnpinm_column_prior_year(df, column="providerAnyStrokeAnnualVolume",
                                                        gapFill=0).collect()}
        assert out == {2020: None, 2022: 0}

    def test_gapfill_zero_threads_through_to_volume_column(self, spark):
        # The wrapper forwards gapFill: a >1-year gap on a volume column records 0,
        # the first observed year stays null.
        from cms.stays import add_orgnpinm_column_prior_year
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_orgnpinm_column_prior_year(df, column="providerSepticShockAnnualVolume",
                                                        gapFill=0).collect()}
        assert out == {2020: None, 2022: 0}

    def test_gapfill_defaults_to_none(self, spark):
        # Without gapFill the wrapper leaves gap years null (proportion/index-safe default).
        from cms.stays import add_orgnpinm_column_prior_year
        df = _make_prior_df(spark, [(100, 2020, 5), (100, 2022, 15)])
        out = {r["THRU_DT_YEAR"]: r["providerSepticShockAnnualVolumePrior"]
               for r in add_orgnpinm_column_prior_year(df, column="providerSepticShockAnnualVolume").collect()}
        assert out == {2020: None, 2022: None}


# ============================================================
# End-to-end pipeline helpers for add_source_and_destination_info.
#
# The function expects:
#   - staysDF post-get_unique_stays with DSYSRTKY, PROVIDER, ORGNPINM,
#     ADMSN_DT_DAY, THRU_DT_DAY, plus DEATH_DT_DAY and the observable-day
#     bounds (see _add_null_bene_columns).
#   - cmsDFS dict mapping "ipBase"/"snfBase"/"hhaBase"/"hospBase" to base DFs
#     with DSYSRTKY, PROVIDER, ORGNPINM, ADMSN_DT_DAY, THRU_DT_DAY, losDays.
#     cmsDFS["ipBase"] additionally needs rehabilitation and ltcHospital.
#
# Upstream chain per base DF:
#   make_real_claim_df -> add_admission_date_info -> add_through_date_info
#     -> add_losDays
#
# For ipBase we additionally simulate the NPI provider join by left-joining
# (CLAIMNO, rehabilitationFromTaxonomyPrimary, ltcHospital) and then running
# the real add_rehabilitation, which OR's the taxonomy flag with the
# CCN-derived rehabilitationFromCCN. This mirrors the MBSF death-join
# simulation pattern called out in the project's end-to-end testing
# convention.
# ============================================================

# Default non-rehab CCN: substring(3,4) = "0001" which is < 3025.
_NON_REHAB_CCN = "OH0001"
# CCN-derived rehab: substring(3,4) = "3050" which is in [3025, 3099].
_REHAB_CCN = "OH3050"


def _ip_src_dest_row(claimno, *, dsysrtky, orgnpinm, admsn_dt, thru_dt,
                     provider=_NON_REHAB_CCN, rehab_taxonomy=0, ltc=0):
    """ipBase-shaped row. _rehab_taxonomy/_ltc are stripped before schema
    load and injected post-load to simulate add_provider_npi_info."""
    return {
        "DSYSRTKY": dsysrtky, "CLAIMNO": claimno, "ORGNPINM": orgnpinm,
        "PROVIDER": provider, "ADMSN_DT": admsn_dt, "THRU_DT": thru_dt,
        "_rehab_taxonomy": rehab_taxonomy, "_ltc": ltc,
    }


def _snf_src_dest_row(claimno, *, dsysrtky, orgnpinm, admsn_dt, thru_dt,
                      provider=_NON_REHAB_CCN):
    return {
        "DSYSRTKY": dsysrtky, "CLAIMNO": claimno, "ORGNPINM": orgnpinm,
        "PROVIDER": provider, "ADMSN_DT": admsn_dt, "THRU_DT": thru_dt,
    }


def _hha_src_dest_row(claimno, *, dsysrtky, orgnpinm, hhstrtdt, thru_dt,
                      provider=_NON_REHAB_CCN):
    return {
        "DSYSRTKY": dsysrtky, "CLAIMNO": claimno, "ORGNPINM": orgnpinm,
        "PROVIDER": provider, "HHSTRTDT": hhstrtdt, "THRU_DT": thru_dt,
    }


def _hosp_src_dest_row(claimno, *, dsysrtky, orgnpinm, hspcstrt, thru_dt,
                       provider=_NON_REHAB_CCN):
    return {
        "DSYSRTKY": dsysrtky, "CLAIMNO": claimno, "ORGNPINM": orgnpinm,
        "PROVIDER": provider, "HSPCSTRT": hspcstrt, "THRU_DT": thru_dt,
    }


def _prep_ipBase(spark, rows):
    """Build ipBase upstream chain incl. simulated NPI join. Empty rows yield
    a schema-valid empty DF for cmsDFS slots that should have no IP claims."""
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info, add_losDays, add_rehabilitation
    schema_rows = [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows]
    df = make_real_claim_df(spark, "ipBase", schema_rows)
    df = add_admission_date_info(df, "ip")
    df = add_through_date_info(df)
    df = add_losDays(df)
    if rows:
        npi_sim = spark.createDataFrame(
            [(r["CLAIMNO"], r["_rehab_taxonomy"], r["_ltc"]) for r in rows],
            "CLAIMNO int, rehabilitationFromTaxonomyPrimary int, ltcHospital int")
        df = df.join(npi_sim, on="CLAIMNO", how="left")
    else:
        df = (df.withColumn("rehabilitationFromTaxonomyPrimary", F.lit(0))
                .withColumn("ltcHospital", F.lit(0)))
    df = add_rehabilitation(df)
    return df


def _prep_snfBase(spark, rows):
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info, add_losDays
    df = make_real_claim_df(spark, "snfBase", rows)
    df = add_admission_date_info(df, "snf")
    df = add_through_date_info(df)
    df = add_losDays(df)
    return df


def _prep_hhaBase(spark, rows):
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info, add_losDays
    df = make_real_claim_df(spark, "hhaBase", rows)
    df = add_admission_date_info(df, "hha")
    df = add_through_date_info(df)
    df = add_losDays(df)
    return df


def _prep_hospBase(spark, rows):
    from cms.utilities import add_through_date_info
    from cms.base import add_admission_date_info, add_losDays
    df = make_real_claim_df(spark, "hospBase", rows)
    df = add_admission_date_info(df, "hosp")
    df = add_through_date_info(df)
    df = add_losDays(df)
    return df


def _build_cmsDFS(spark, ip_rows=None, snf_rows=None, hha_rows=None, hosp_rows=None):
    return {
        "ipBase":   _prep_ipBase(spark,   ip_rows   or []),
        "snfBase":  _prep_snfBase(spark,  snf_rows  or []),
        "hhaBase":  _prep_hhaBase(spark,  hha_rows  or []),
        "hospBase": _prep_hospBase(spark, hosp_rows or []),
    }


def _add_null_bene_columns(staysDF):
    """Adds the columns add_source_and_destination_info assumes on staysDF but
    which the prep chains here do not produce: DEATH_DT_DAY (null = alive, as
    the MBSF join would leave a living beneficiary) and the observable-day
    bounds (null = censoring disabled, as add_preliminary_info stamps when not
    given firstObservableDay). Died/censor tests override them relative to
    THRU_DT_DAY."""
    return (staysDF
            .withColumn("DEATH_DT_DAY", F.lit(None).cast(IntegerType()))
            .withColumn("firstObservableDay", F.lit(None).cast(IntegerType()))
            .withColumn("lastObservableDay", F.lit(None).cast(IntegerType())))


def _ip_staysDF_from(spark, ip_rows):
    """IP-cohort staysDF: prep ipBase + collapse via get_unique_stays."""
    from cms.stays import get_unique_stays
    return _add_null_bene_columns(
        get_unique_stays(_prep_ipBase(spark, ip_rows), claimType="ip"))


def _snf_staysDF_from(spark, snf_rows):
    """SNF-cohort staysDF for the claimType="snf" tests."""
    from cms.stays import get_unique_stays
    return _add_null_bene_columns(
        get_unique_stays(_prep_snfBase(spark, snf_rows), claimType="snf"))


def _op_src_dest_row(claimno, *, dsysrtky, orgnpinm, thru_dt, provider=_NON_REHAB_CCN):
    """opBase-shaped row. op has no admission date (the opBase schema has no
    ADMSN_DT), so an op visit is a single day: its through date."""
    return {
        "DSYSRTKY": dsysrtky, "CLAIMNO": claimno, "ORGNPINM": orgnpinm,
        "PROVIDER": provider, "THRU_DT": thru_dt,
    }


def _prep_opBase(spark, rows):
    """Build opBase upstream chain: no add_admission_date_info / add_losDays
    (op gets neither in add_preliminary_info), so THRU_DT_DAY is the only day."""
    from cms.utilities import add_through_date_info
    df = make_real_claim_df(spark, "opBase", rows)
    df = add_through_date_info(df)
    return df


def _op_staysDF_from(spark, op_rows):
    """OP-cohort staysDF: prep opBase + collapse via get_unique_stays(op)."""
    from cms.stays import get_unique_stays
    return _add_null_bene_columns(
        get_unique_stays(_prep_opBase(spark, op_rows), claimType="op"))


# ============================================================
# End-to-end tests for add_source_and_destination_info
# ============================================================

class TestAddSourceAndDestinationInfo:

    # ---- A. Output schema ----

    def test_output_columns_added(self, spark):
        from cms.stays import add_source_and_destination_info
        ip_rows = [_ip_src_dest_row(1, dsysrtky=1, orgnpinm=100,
                                    admsn_dt=20200110, thru_dt=20200115)]
        staysDF = _ip_staysDF_from(spark, ip_rows)
        cmsDFS = _build_cmsDFS(spark, ip_rows=ip_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS)
        for col in ("admissionSource", "admissionSourceLag",
                    "thruDestination", "thruDestinationLag",
                    "otherStaysOnAdmission", "otherStaysOnAdmissionPrev",
                    "otherStaysOnThru", "otherStaysOnThruNext"):
            assert col in out.columns
        for col in ("DSYSRTKY", "CLAIMNO", "ADMSN_DT_DAY", "THRU_DT_DAY"):
            assert col in out.columns

    # ---- B / C. Home fallback + self-exclusion regression ----

    def test_self_only_returns_home_for_both(self, spark):
        # Primary regression test for the self-inclusion bug the refactor
        # fixed. Without the not_self lambda the row's own losDays contains
        # ADMSN_DT_DAY and THRU_DT_DAY, and both columns would resolve to
        # "ipOther" instead of "home".
        from cms.stays import add_source_and_destination_info
        ip_rows = [_ip_src_dest_row(1, dsysrtky=1, orgnpinm=100,
                                    admsn_dt=20200110, thru_dt=20200115)]
        staysDF = _ip_staysDF_from(spark, ip_rows)
        cmsDFS = _build_cmsDFS(spark, ip_rows=ip_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    def test_beneficiary_absent_from_cmsDFS_returns_home(self, spark):
        # Exercises the .isNull() branch of _resolve_setting: the
        # beneficiary in staysDF has no rows in any cmsDFS entry, so the
        # left-outer join leaves otherStays null.
        from cms.stays import add_source_and_destination_info
        stays_rows = [_ip_src_dest_row(1, dsysrtky=1, orgnpinm=100,
                                       admsn_dt=20200110, thru_dt=20200115)]
        staysDF = _ip_staysDF_from(spark, stays_rows)
        other_rows = [_ip_src_dest_row(99, dsysrtky=999, orgnpinm=100,
                                       admsn_dt=20200110, thru_dt=20200115)]
        cmsDFS = _build_cmsDFS(spark, ip_rows=other_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    def test_split_claim_stay_self_excludes(self, spark):
        # Two interim IP claims for the same stay (same stay key) get
        # collapsed into a single stay entry by _per_stay_index, and the
        # not_self comparison still drops it. Result: "home" because there
        # are no other-claim entries.
        from cms.stays import add_source_and_destination_info
        ip_rows = [
            _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                             admsn_dt=20200110, thru_dt=20200115),
            _ip_src_dest_row(11, dsysrtky=1, orgnpinm=100,
                             admsn_dt=20200110, thru_dt=20200120),
        ]
        staysDF = _ip_staysDF_from(spark, ip_rows)
        cmsDFS = _build_cmsDFS(spark, ip_rows=ip_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    # ---- C2. Self-exclusion is type-aware ----
    # "Self" means a same-type identity match: the otherStayKey struct carries
    # the claim type, so a stay of ANOTHER type sharing beneficiary, provider,
    # NPI and day (swing-bed billing) is a genuine neighbour, while the same
    # four fields plus the same type still exclude the stay itself whatever
    # ipRehab/ipLtc/ipOther label it was indexed under.

    def test_swing_bed_snf_with_identical_keys_is_not_self(self, spark):
        # Single-day SNF segment billed under the SAME provider and NPI,
        # ending on the ip admission day: its (DSYSRTKY, PROVIDER, ORGNPINM,
        # day) identity equals the ip stay's. Without the claimType key field
        # it was excluded as "self", and being single-day the lag-1 tier
        # could not rescue it: the admission read "home".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=100,
                                admsn_dt=20200115, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 0

    def test_swing_bed_multiday_snf_matches_on_the_day_itself(self, spark):
        # Multi-day variant: the exclusion removes an entry from BOTH tiers,
        # so before the claimType key field this also read "home" -- the
        # day-before tier could not rescue an entry discarded as "self".
        # The on-the-day match must win with lag 0.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=100,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 0

    def test_rehab_hospital_stay_still_excludes_itself(self, spark):
        # The key's claimType field is the source type ("ip"), not the
        # ipRehab index label: a rehab hospital's own stay must still be
        # recognized as "self" even though its label differs from anything
        # named "ip".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115,
                               rehab_taxonomy=1)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    def test_snf_cohort_still_excludes_its_own_snf_stay(self, spark):
        # Same-type identity match for a non-ip cohort: the snf staysDF row
        # and its own index entry share type "snf" and all four keys, so the
        # exclusion still applies and both columns fall back to "home".
        from cms.stays import add_source_and_destination_info
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=100,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _snf_staysDF_from(spark, [snf])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="snf").collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    # ---- D. Source identification (admissionSource) ----

    def test_admission_source_snf(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"

    def test_admission_source_hosp(self, spark):
        # "hosp" = hospice in this codebase (add_admission_date_info copies
        # HSPCSTRT to ADMSN_DT when claimType="hosp").
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "hosp"

    def test_hha_claims_are_not_a_setting(self, spark):
        # get_otherStays no longer indexes hhaBase, so an HHA claim covering the
        # admission day resolves to "home" on both sides rather than to "hha".
        # These rows are built with a populated HHSTRTDT, i.e. the best case the
        # real file never provides -- even then home health is not a setting here.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        hha = _hha_src_dest_row(40, dsysrtky=1, orgnpinm=400,
                                hhstrtdt=20200110, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], hha_rows=[hha])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "home"
        assert out[0]["admissionSourceLag"] is None
        assert out[0]["thruDestination"] == "home"
        assert out[0]["thruDestinationLag"] is None

    def test_admission_source_ipRehab(self, spark):
        # Prior IP stay with rehabilitation=1 (CCN-derived: PROVIDER starts
        # with two letters then "3050", landing in [3025, 3099]).
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        rehab = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200110, thru_dt=20200115,
                                 provider=_REHAB_CCN)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, rehab])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipRehab"

    def test_admission_source_ipLtc(self, spark):
        # Prior IP stay with ltcHospital=1 (simulated NPI-join flag).
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        ltc = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                               admsn_dt=20200110, thru_dt=20200115, ltc=1)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, ltc])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipLtc"

    def test_admission_source_ipOther(self, spark):
        # Prior IP stay with neither flag, different ORGNPINM so the stay key
        # doesn't collide with the current stay's.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        other = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, other])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipOther"

    # ---- E. Destination identification (thruDestination) ----

    def test_thru_destination_snf(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200120, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"

    def test_thru_destination_hosp(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200120, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "hosp"

    def test_thru_destination_ipRehab(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        rehab = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200120, thru_dt=20200125,
                                 provider=_REHAB_CCN)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, rehab])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "ipRehab"

    def test_thru_destination_ipLtc(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        ltc = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                               admsn_dt=20200120, thru_dt=20200125, ltc=1)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, ltc])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "ipLtc"

    def test_thru_destination_ipOther(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        other = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200120, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, other])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "ipOther"

    # ---- E2. Two-day destination window (ip) + thruDestinationLag ----

    def test_thru_destination_same_day_has_lag_zero(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200120, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 0

    def test_thru_destination_day_after_is_matched_with_lag_one(self, spark):
        # The case the one-day window scored as "home": the SNF is dated the day
        # after the acute discharge, which is how post-acute transfers usually
        # arrive, so its losDays never contains THRU_DT_DAY.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200121, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 1

    def test_thru_destination_two_days_after_is_home(self, spark):
        # The far edge of the window: day+2 is outside it, so this stays "home".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200122, thru_dt=20200125)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "home"
        assert out[0]["thruDestinationLag"] is None

    def test_home_destination_has_null_lag(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "home"
        assert out[0]["thruDestinationLag"] is None

    def test_discharge_day_outranks_priority_on_the_day_after(self, spark):
        # Chronology beats _SOURCE_DEST_PRIORITY: the SNF covers the discharge
        # day, the hospice starts the day after. Resolving the two days as one
        # pooled set would return "hosp" (hosp > snf); resolving day-of first
        # returns the SNF, which is where the discharge actually went.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200120, thru_dt=20200125)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200121, thru_dt=20200130)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 0

    def test_priority_still_breaks_ties_within_the_day_after(self, spark):
        # Both settings start the day after, so the day-of tier is empty and the
        # priority order decides the day-after tier: hosp > snf.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200121, thru_dt=20200125)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200121, thru_dt=20200130)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "hosp"
        assert out[0]["thruDestinationLag"] == 1

    # ---- E3. Died fallback (thruDestination) ----
    # "died" replaces only the "home" fallback: it fires when no other stay
    # matched either destination tier and DEATH_DT_DAY <= THRU_DT_DAY. The
    # builders add DEATH_DT_DAY null (alive); these tests override it
    # relative to THRU_DT_DAY.

    def test_died_in_hospital_is_died_not_home(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "died"
        assert out[0]["thruDestinationLag"] is None
        assert out[0]["admissionSource"] == "home"

    def test_death_before_through_day_is_died(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY") - 2))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "died"

    def test_death_day_after_discharge_is_home(self, spark):
        # Death on THRU_DT_DAY + 1 is ambiguous -- the patient may genuinely
        # have gone home and died there -- so the lag-1 tier does not extend
        # to death and the row stays "home".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY") + 1))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "home"
        assert out[0]["thruDestinationLag"] is None

    def test_overlap_on_boundary_day_outranks_died(self, spark):
        # Same-day transfer where the patient dies at the receiving setting:
        # the sending stay's destination is still that setting.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200115, thru_dt=20200115)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 0

    def test_day_after_tier_outranks_died(self, spark):
        # Discharge to hospice dated the day after, death on the discharge
        # day: both destination tiers precede the died check, so the hospice
        # election wins with lag 1.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200110, thru_dt=20200115)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200116, thru_dt=20200120)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "hosp"
        assert out[0]["thruDestinationLag"] == 1

    def test_op_died_on_visit_day(self, spark):
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        staysDF = (_op_staysDF_from(spark, [op])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark)
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "died"
        assert out[0]["thruDestinationLag"] is None

    # ---- E4. Edge censoring (firstObservableDay / lastObservableDay) ----
    # A "home" fallback on the pull's boundary day is an artifact -- the
    # neighbouring claim would be in an unloaded year -- so it becomes null.
    # Only the fallback is censored: matches and deaths on the boundary day
    # are actually observed and are kept. The builders stamp the bounds null
    # (censoring off); these tests override them relative to the stay's own
    # boundary day.

    def test_discharge_on_last_observable_day_is_null(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20201220, thru_dt=20201231)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("lastObservableDay", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] is None
        assert out[0]["thruDestinationLag"] is None
        assert out[0]["admissionSource"] == "home"

    def test_discharge_day_before_edge_is_still_home(self, spark):
        # The day after this discharge is the boundary day itself, which the
        # pull still covers, so the fallback remains a real "home".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20201220, thru_dt=20201230)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("lastObservableDay", F.col("THRU_DT_DAY") + 1))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "home"

    def test_same_day_match_kept_on_last_observable_day(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20201220, thru_dt=20201231)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20201231, thru_dt=20201231)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("lastObservableDay", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 0

    def test_died_kept_on_last_observable_day(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20201220, thru_dt=20201231)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("lastObservableDay", F.col("THRU_DT_DAY"))
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["thruDestination"] == "died"

    def test_admission_on_first_observable_day_is_null(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200101, thru_dt=20200110)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("firstObservableDay", F.col("ADMSN_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] is None
        assert out[0]["admissionSourceLag"] is None
        assert out[0]["thruDestination"] == "home"

    def test_admission_day_after_edge_is_still_home(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200102, thru_dt=20200110)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("firstObservableDay", F.col("ADMSN_DT_DAY") - 1))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "home"

    def test_source_match_kept_on_first_observable_day(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200101, thru_dt=20200110)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200101, thru_dt=20200101)
        staysDF = (_ip_staysDF_from(spark, [cur])
                   .withColumn("firstObservableDay", F.col("ADMSN_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 0

    def test_op_visit_on_edges_is_null_on_the_censored_side(self, spark):
        # op tests both sides from THRU_DT_DAY: on the first observable day
        # the source window's thru-1 is uncovered, on the last the
        # destination window's thru+1 is.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        cmsDFS = _build_cmsDFS(spark)
        first = (_op_staysDF_from(spark, [op])
                 .withColumn("firstObservableDay", F.col("THRU_DT_DAY")))
        out = add_source_and_destination_info(first, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] is None
        assert out[0]["thruDestination"] == "home"
        last = (_op_staysDF_from(spark, [op])
                .withColumn("lastObservableDay", F.col("THRU_DT_DAY")))
        out = add_source_and_destination_info(last, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] is None

    def test_admission_source_same_day_has_lag_zero(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        prior = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[prior])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 0

    def test_admission_source_day_before_is_matched_with_lag_one(self, spark):
        # The source-side mirror of the destination case: the sending stay ends
        # the day BEFORE this admission, so its losDays never contains
        # ADMSN_DT_DAY and the one-day window scored it as "home".
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        prior = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  admsn_dt=20200110, thru_dt=20200114)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[prior])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 1

    def _source_of_first(self, spark, ip_rows, snf_rows=None):
        """(admissionSource, admissionSourceLag, thruDestination) of ip_rows[0]."""
        from cms.stays import add_source_and_destination_info
        staysDF = _ip_staysDF_from(spark, ip_rows[:1])
        cmsDFS = _build_cmsDFS(spark, ip_rows=ip_rows, snf_rows=snf_rows)
        row = add_source_and_destination_info(staysDF, cmsDFS).first()
        return (row["admissionSource"], row["admissionSourceLag"], row["thruDestination"])

    def test_one_day_stay_does_not_take_the_stay_it_moves_to_as_source(self, spark):
        # Same-day transfer: the receiving stay covers this stay's admission
        # day, but it starts that day and runs on, so the patient went there.
        sending = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                   admsn_dt=20200115, thru_dt=20200115)
        receiving = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                     admsn_dt=20200115, thru_dt=20200120)
        assert self._source_of_first(spark, [sending, receiving]) == ("home", None, "ipOther")

    def test_receiving_stay_keeps_the_one_day_stay_as_source(self, spark):
        sending = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                   admsn_dt=20200115, thru_dt=20200115)
        receiving = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                     admsn_dt=20200115, thru_dt=20200120)
        assert self._source_of_first(spark, [receiving, sending]) == ("ipOther", 0, "home")

    def test_one_day_stay_does_not_take_a_snf_starting_that_day_as_source(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200115, thru_dt=20200125)
        assert self._source_of_first(spark, [cur], [snf]) == ("home", None, "snf")

    def test_one_day_stay_keeps_a_stay_ending_that_day_as_source(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200115)
        receiving = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                     admsn_dt=20200115, thru_dt=20200120)
        prior = _snf_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  admsn_dt=20200110, thru_dt=20200115)
        assert self._source_of_first(spark, [cur, receiving], [prior])[:2] == ("snf", 0)

    def test_one_day_stay_still_finds_a_source_the_day_before(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200115)
        receiving = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                     admsn_dt=20200115, thru_dt=20200120)
        prior = _snf_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  admsn_dt=20200110, thru_dt=20200114)
        assert self._source_of_first(spark, [cur, receiving], [prior])[:2] == ("snf", 1)

    def test_two_one_day_stays_stay_symmetric(self, spark):
        # Nothing says which came first, so each is the other's source.
        first = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                 admsn_dt=20200115, thru_dt=20200115)
        second = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  admsn_dt=20200115, thru_dt=20200115)
        assert self._source_of_first(spark, [first, second])[:2] == ("ipOther", 0)

    def test_longer_stay_keeps_a_stay_starting_the_same_day_as_source(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200118)
        other = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200115, thru_dt=20200120)
        assert self._source_of_first(spark, [cur, other])[:2] == ("ipOther", 0)

    def _destination_of_first(self, spark, ip_rows, snf_rows=None, dies=False, last_day=False):
        """(thruDestination, thruDestinationLag) of ip_rows[0], which ends on
        the beneficiary's death day with dies and on lastObservableDay with last_day."""
        from cms.stays import add_source_and_destination_info
        staysDF = _ip_staysDF_from(spark, ip_rows[:1])
        if dies:
            staysDF = staysDF.withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY"))
        if last_day:
            staysDF = staysDF.withColumn("lastObservableDay", F.col("THRU_DT_DAY"))
        cmsDFS = _build_cmsDFS(spark, ip_rows=ip_rows, snf_rows=snf_rows)
        row = add_source_and_destination_info(staysDF, cmsDFS).first()
        return (row["thruDestination"], row["thruDestinationLag"])

    def _one_day_stay_after_a_transfer(self):
        """(a one-day stay on Jan 15, the stay that sent the patient to it, which ended that day)."""
        return (_ip_src_dest_row(10, dsysrtky=1, orgnpinm=200, admsn_dt=20200115, thru_dt=20200115),
                _ip_src_dest_row(20, dsysrtky=1, orgnpinm=100, admsn_dt=20200110, thru_dt=20200115))

    def test_one_day_stay_does_not_take_the_stay_it_came_from_as_destination(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        assert self._destination_of_first(spark, [cur, sending]) == ("home", None)

    def test_sending_stay_keeps_the_one_day_stay_as_destination(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        assert self._destination_of_first(spark, [sending, cur]) == ("ipOther", 0)

    def test_one_day_stay_after_a_transfer_shows_the_death(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        assert self._destination_of_first(spark, [cur, sending], dies=True) == ("died", None)

    def test_one_day_stay_after_a_transfer_still_finds_the_day_after(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        snf = _snf_src_dest_row(30, dsysrtky=1, orgnpinm=300, admsn_dt=20200116, thru_dt=20200125)
        assert self._destination_of_first(spark, [cur, sending], [snf]) == ("snf", 1)

    def test_one_day_stay_after_a_transfer_is_censored_on_the_last_day(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        assert self._destination_of_first(spark, [cur, sending], last_day=True) == (None, None)

    def test_one_day_stay_does_not_take_a_snf_ending_that_day_as_destination(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=20200110, thru_dt=20200115)
        assert self._destination_of_first(spark, [cur], [snf]) == ("home", None)

    def test_one_day_stay_keeps_the_stay_it_moves_to_as_destination(self, spark):
        (cur, sending) = self._one_day_stay_after_a_transfer()
        receiving = _ip_src_dest_row(30, dsysrtky=1, orgnpinm=300, admsn_dt=20200115, thru_dt=20200120)
        assert self._destination_of_first(spark, [cur, sending, receiving]) == ("ipOther", 0)

    def test_one_day_stay_inside_a_longer_stay_keeps_it_as_destination(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=20200110, thru_dt=20200120)
        assert self._destination_of_first(spark, [cur], [snf]) == ("snf", 0)

    def test_two_one_day_stays_stay_symmetric_as_destinations(self, spark):
        first = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115, thru_dt=20200115)
        second = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=20200115, thru_dt=20200115)
        assert self._destination_of_first(spark, [first, second]) == ("ipOther", 0)

    def test_longer_stay_keeps_a_stay_ending_the_same_day_as_destination(self, spark):
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200112, thru_dt=20200115)
        other = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=20200110, thru_dt=20200115)
        assert self._destination_of_first(spark, [cur, other]) == ("ipOther", 0)

    def test_admission_source_two_days_before_is_home(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        prior = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  admsn_dt=20200110, thru_dt=20200113)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[prior])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "home"
        assert out[0]["admissionSourceLag"] is None

    def test_admission_day_outranks_priority_on_the_day_before(self, spark):
        # Proximity beats _SOURCE_DEST_PRIORITY on the source side too: the SNF
        # covers the admission day, the hospice ended the day before. Pooling the
        # two days would return "hosp" (hosp > snf).
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200105, thru_dt=20200114)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur], snf_rows=[snf], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["admissionSourceLag"] == 0

    def test_transfer_dated_a_day_apart_agrees_from_both_sides(self, spark):
        # The reason both windows reach away from their own stay: hospital A
        # discharges on the 20th, hospital B admits on the 21st. A's destination
        # and B's source must both find the other at lag 1.
        from cms.stays import add_source_and_destination_info
        sending = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                   admsn_dt=20200115, thru_dt=20200120)
        receiving = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                     admsn_dt=20200121, thru_dt=20200126)
        cmsDFS = _build_cmsDFS(spark, ip_rows=[sending, receiving])
        out = {r["ORGNPINM"]: r for r in add_source_and_destination_info(
            _ip_staysDF_from(spark, [sending, receiving]), cmsDFS).collect()}
        assert out[100]["thruDestination"] == "ipOther"
        assert out[100]["thruDestinationLag"] == 1
        assert out[200]["admissionSource"] == "ipOther"
        assert out[200]["admissionSourceLag"] == 1

    # ---- F. Priority cascade (adjacent pairs in _SOURCE_DEST_PRIORITY) ----

    def test_priority_hosp_beats_ipRehab(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200110, thru_dt=20200115)
        rehab = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200110, thru_dt=20200115,
                                 provider=_REHAB_CCN)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, rehab], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "hosp"

    def test_priority_ipRehab_beats_snf(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        rehab = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                 admsn_dt=20200110, thru_dt=20200115,
                                 provider=_REHAB_CCN)
        snf = _snf_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, rehab], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipRehab"

    def test_priority_snf_beats_ipLtc(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        snf = _snf_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                admsn_dt=20200110, thru_dt=20200115)
        ltc = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                               admsn_dt=20200110, thru_dt=20200115, ltc=1)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, ltc], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"

    def test_priority_ipLtc_beats_ipOther(self, spark):
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        ltc = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                               admsn_dt=20200110, thru_dt=20200115, ltc=1)
        other = _ip_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                 admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, ltc, other])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipLtc"

    # ---- G. IP sub-bucketing edge case (both flags) ----

    def test_both_rehab_and_ltc_flags_resolves_to_ipRehab(self, spark):
        # An ipBase row with both rehab=1 and ltc=1 contributes to BOTH
        # ipRehab and ipLtc buckets. Under priority (ipRehab > ipLtc),
        # ipRehab wins. Pinning this behaviour: if the bucket filters are
        # made mutually exclusive later, update this test.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        both = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115,
                                provider=_REHAB_CCN, ltc=1)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, both])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipRehab"

    # ---- H. Cross-beneficiary independence ----

    def test_beneficiaries_independent(self, spark):
        # A's prior SNF must not affect B (no claims) and vice versa.
        from cms.stays import add_source_and_destination_info
        a_cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                 admsn_dt=20200115, thru_dt=20200120)
        a_snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  admsn_dt=20200110, thru_dt=20200115)
        b_cur = _ip_src_dest_row(11, dsysrtky=2, orgnpinm=100,
                                 admsn_dt=20200201, thru_dt=20200205)
        staysDF = _ip_staysDF_from(spark, [a_cur, b_cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[a_cur, b_cur], snf_rows=[a_snf])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        by_dsys = {r["DSYSRTKY"]: r for r in out}
        assert by_dsys[1]["admissionSource"] == "snf"
        assert by_dsys[2]["admissionSource"] == "home"

    # ---- I. claimType kwarg ----

    def test_claimType_snf_self_excludes_snf_stay(self, spark):
        # With claimType="snf", _stay_keys uses THRU_DT_DAY, so the current
        # SNF stay's struct matches the snf bucket entry and self-exclusion
        # fires correctly. Result: "home".
        from cms.stays import add_source_and_destination_info
        snf_rows = [_snf_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                      admsn_dt=20200110, thru_dt=20200115)]
        staysDF = _snf_staysDF_from(spark, snf_rows)
        cmsDFS = _build_cmsDFS(spark, snf_rows=snf_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="snf").collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "home"

    def test_claimType_mismatch_breaks_self_exclusion(self, spark):
        # Same SNF cohort, but the caller forgets the kwarg and the function
        # uses claimType="ip" defaults. The stay-key struct mismatch (current
        # keyed on ADMSN_DT_DAY, snf entry keyed on THRU_DT_DAY) means
        # not_self does NOT fire on the row's own entry: the SNF stay "finds
        # itself" via the snf bucket and admissionSource = "snf". Documents
        # that claimType is load-bearing.
        from cms.stays import add_source_and_destination_info
        snf_rows = [_snf_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                                      admsn_dt=20200110, thru_dt=20200115)]
        staysDF = _snf_staysDF_from(spark, snf_rows)
        cmsDFS = _build_cmsDFS(spark, snf_rows=snf_rows)
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "snf"

    # ---- J. Stay-level granularity (no double-counting split claims) ----

    def test_split_other_stay_not_double_counted(self, spark):
        # A beneficiary has 2 interim IP claims for the SAME prior stay plus
        # 1 IP claim for the CURRENT stay (different ADMSN_DT_DAY + different
        # ORGNPINM). _per_stay_index should collapse the two interim claims
        # into a single stay entry, so otherStaysOnAdmission has size 1, not 2.
        from cms.stays import add_source_and_destination_info
        cur = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100,
                               admsn_dt=20200115, thru_dt=20200120)
        prior_a = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                   admsn_dt=20200110, thru_dt=20200113)
        prior_b = _ip_src_dest_row(21, dsysrtky=1, orgnpinm=200,
                                   admsn_dt=20200110, thru_dt=20200115)
        staysDF = _ip_staysDF_from(spark, [cur])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[cur, prior_a, prior_b])
        out = add_source_and_destination_info(staysDF, cmsDFS).collect()
        assert out[0]["admissionSource"] == "ipOther"
        assert len(out[0]["otherStaysOnAdmission"]) == 1

    # ---- K. op claimType: single-day visit, direction from the stay's endpoints ----
    #
    # An op ED visit is a single day (its through date, D). With claimType="op":
    #   source (admissionSource): an other stay counts iff its losDays spans BOTH D-1 and D
    #     (the patient was in it right up to the visit; a stay ending on D-1 means home).
    #   dest (thruDestination) tier 0 (lag 0): the stay continues past D (spans D and D+1)
    #     OR starts on D (covers D but not D-1) -- a stay beginning on the visit day can
    #     only be somewhere the patient went TO, so same-day admissions count even when
    #     discharged the same day. Tier 1 (lag 1): the stay starts on D+1 (the
    #     after-midnight admission). A stay merely ending on D is the source seen from
    #     the other side, not a destination.
    # These dates are consecutive calendar days, which map to consecutive THRU_DT_DAY
    # indices, so 20200114 / 20200115 / 20200116 are D-1 / D / D+1. op is never in the
    # otherStays index, so self-exclusion is moot; the op stay is only ever the probe.

    def test_op_admission_source_snf(self, spark):
        # SNF spanning 20200110-20200115 covers both D-1 and D -> source=snf.
        # It ends on D having started earlier (covers D-1, not D+1), so it is
        # not a destination -> home.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert len(out) == 1
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["thruDestination"] == "home"

    def test_op_source_excludes_stay_ending_day_before(self, spark):
        # SNF ending on D-1 (20200114) covers D-1 but not D, so it fails the
        # "both D-1 AND D" source rule -> home. This is the key difference from
        # a plain overlap: a stay the patient left the day before is not a source.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200114)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    def test_op_thru_destination_snf(self, spark):
        # SNF spanning 20200115-20200120 covers both D and D+1 -> dest=snf,
        # lag 0. It does NOT cover D-1, so it is not a source -> home.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200115, thru_dt=20200120)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "snf"
        assert out[0]["thruDestinationLag"] == 0
        assert out[0]["admissionSource"] == "home"

    def test_op_after_midnight_admission_is_destination_with_lag_one(self, spark):
        # An ip stay admitting on D+1 (20200116) is the after-midnight
        # admission: the patient sat in the ED past midnight and the claim is
        # dated the next day. The old "both D AND D+1" rule scored this
        # "home"; it is now the destination's fallback tier, lag 1.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200116, thru_dt=20200120)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "ipOther"
        assert out[0]["thruDestinationLag"] == 1
        assert out[0]["admissionSource"] == "home"

    def test_op_source_and_destination_differ(self, spark):
        # The two windows look in opposite directions, so they can resolve to
        # different settings: a SNF the patient came from (spans into D) and an
        # ip stay the patient went to (spans out of D).
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115)   # D-1 and D
        ip = _ip_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                              admsn_dt=20200115, thru_dt=20200118)      # D and D+1
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip], snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["thruDestination"] == "ipOther"

    def test_op_stay_spanning_both_boundaries_is_source_and_destination(self, spark):
        # A hospice stay spanning 20200110-20200120 covers D-1, D, and D+1, so
        # it satisfies both windows -> source=hosp AND dest=hosp.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        hosp = _hosp_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                  hspcstrt=20200110, thru_dt=20200120)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "hosp"
        assert out[0]["thruDestination"] == "hosp"

    def test_op_no_overlap_returns_home(self, spark):
        # A beneficiary with a stay nowhere near the ED day -> home on both.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200201, thru_dt=20200205)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "home"
        assert out[0]["thruDestination"] == "home"

    def test_op_destination_priority_hosp_over_ipOther(self, spark):
        # Two settings both satisfy the destination window {D, D+1}: an ipOther
        # stay and a hospice stay. _SOURCE_DEST_PRIORITY puts hosp above ipOther,
        # so dest=hosp. Neither covers D-1, so source=home.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200116)      # D and D+1
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200115, thru_dt=20200117)  # D and D+1
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "hosp"
        assert out[0]["admissionSource"] == "home"

    # ---- K2. op destination: starts-on-D tier ----

    def test_op_same_day_single_day_admission_is_destination(self, spark):
        # ip stay admitted AND discharged on the visit day: covers only D, but
        # it starts on D so it can only be somewhere the patient went to ->
        # destination ipOther, lag 0. It does not cover D-1, so the source
        # stays "home" -- the same stay is never read in both directions.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200115)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "ipOther"
        assert out[0]["thruDestinationLag"] == 0
        assert out[0]["admissionSource"] == "home"

    def test_op_stay_ending_on_visit_day_is_source_only(self, spark):
        # Mirror guard: a SNF stay ending on D covers D but started earlier
        # (covers D-1), so it is the source and must NOT be read as the
        # destination even though it overlaps the visit day.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        snf = _snf_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                                admsn_dt=20200110, thru_dt=20200115)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, snf_rows=[snf])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["admissionSource"] == "snf"
        assert out[0]["thruDestination"] == "home"

    def test_op_starts_on_day_shares_tier_zero_with_continuing_stay(self, spark):
        # A hospice stay continuing past D and an ip stay starting on D are
        # both tier 0, so _SOURCE_DEST_PRIORITY breaks the tie: hosp > ipOther.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200115)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200115, thru_dt=20200120)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "hosp"
        assert out[0]["thruDestinationLag"] == 0

    def test_op_visit_day_tier_outranks_day_after_tier(self, spark):
        # Chronology beats priority across tiers, as for ip: an ip stay
        # starting on D (tier 0) wins over a hospice election starting on D+1
        # (tier 1) even though hosp outranks ipOther within a tier.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200115)
        hosp = _hosp_src_dest_row(30, dsysrtky=1, orgnpinm=300,
                                  hspcstrt=20200116, thru_dt=20200120)
        staysDF = _op_staysDF_from(spark, [op])
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip], hosp_rows=[hosp])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "ipOther"
        assert out[0]["thruDestinationLag"] == 0

    def test_op_same_day_admission_outranks_died(self, spark):
        # Death on the visit day with a same-day admission: the overlap tiers
        # precede the died check, so the stay the patient was admitted to (and
        # died in) is the destination, as for ip.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200115)
        staysDF = (_op_staysDF_from(spark, [op])
                   .withColumn("DEATH_DT_DAY", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "ipOther"

    def test_op_same_day_admission_kept_on_last_observable_day(self, spark):
        # Edge censoring only replaces the "home" fallback: a same-day
        # admission is observed on the visit day itself, so it survives even
        # when D is the pull's last observable day.
        from cms.stays import add_source_and_destination_info
        op = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
        ip = _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200,
                              admsn_dt=20200115, thru_dt=20200115)
        staysDF = (_op_staysDF_from(spark, [op])
                   .withColumn("lastObservableDay", F.col("THRU_DT_DAY")))
        cmsDFS = _build_cmsDFS(spark, ip_rows=[ip])
        out = add_source_and_destination_info(staysDF, cmsDFS,
                                              claimType="op").collect()
        assert out[0]["thruDestination"] == "ipOther"
        assert out[0]["thruDestinationLag"] == 0


# ============================================================
# Tests for get_admittedStays -- left_anti drop of the transferred-in (to)
# admissions from an inpatient stays df, keyed on (DSYSRTKY, ORGNPINM, ADMSN_DT_DAY).
# ============================================================

def _admitted_stays_schema():
    return StructType([
        StructField("DSYSRTKY",     IntegerType(), True),
        StructField("ORGNPINM",     IntegerType(), True),
        StructField("ADMSN_DT_DAY", IntegerType(), True),
        StructField("tag",          StringType(),  True),  # row marker, must survive
    ])


def make_admitted_stays_df(spark, rows):
    """rows: list of (DSYSRTKY, ORGNPINM, ADMSN_DT_DAY, tag)."""
    cols = ["DSYSRTKY", "ORGNPINM", "ADMSN_DT_DAY", "tag"]
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=_admitted_stays_schema())


def _to_transfers_schema():
    # Only the to-prefixed identity columns get_admittedStays reads; extras are ignored.
    return StructType([
        StructField("toDSYSRTKY",       IntegerType(), True),
        StructField("toORGNPINM",       IntegerType(), True),
        StructField("toADMSN_DT_DAY",   IntegerType(), True),
        StructField("fromDSYSRTKY",     IntegerType(), True),
        StructField("fromORGNPINM",     IntegerType(), True),
        StructField("fromADMSN_DT_DAY", IntegerType(), True),
    ])


def make_to_transfers_df(spark, rows):
    """rows: list of (toDSYSRTKY, toORGNPINM, toADMSN_DT_DAY, fromDSYSRTKY, fromORGNPINM, fromADMSN_DT_DAY)."""
    cols = ["toDSYSRTKY", "toORGNPINM", "toADMSN_DT_DAY",
            "fromDSYSRTKY", "fromORGNPINM", "fromADMSN_DT_DAY"]
    return spark.createDataFrame([dict(zip(cols, r)) for r in rows], schema=_to_transfers_schema())


class TestGetAdmittedStays:

    def _tags(self, df):
        return {r["tag"] for r in df.collect()}

    def test_removes_matching_to_admission(self, spark):
        from cms.stays import get_admittedStays
        stays = make_admitted_stays_df(spark, [
            (1, 100, 50, "keep"),         # direct admission
            (2, 100, 60, "transferIn"),   # arrived by transfer -> dropped
        ])
        transfers = make_to_transfers_df(spark, [(2, 100, 60, 9, 200, 55)])
        assert self._tags(get_admittedStays(stays, transfers)) == {"keep"}

    def test_all_three_keys_must_match(self, spark):
        from cms.stays import get_admittedStays
        # Each of these differs from the transfer's to-key in exactly one field -> none dropped.
        stays = make_admitted_stays_df(spark, [
            (2, 100, 60, "exact"),        # will match and drop
            (2, 100, 61, "otherDay"),     # different ADMSN_DT_DAY
            (2, 101, 60, "otherOrg"),     # different ORGNPINM
            (3, 100, 60, "otherBene"),    # different DSYSRTKY
        ])
        transfers = make_to_transfers_df(spark, [(2, 100, 60, 9, 200, 55)])
        assert self._tags(get_admittedStays(stays, transfers)) == {"otherDay", "otherOrg", "otherBene"}

    def test_from_side_is_ignored(self, spark):
        from cms.stays import get_admittedStays
        # A stay matching only the FROM (op) side of the transfer must NOT be dropped.
        stays = make_admitted_stays_df(spark, [(9, 200, 55, "matchesFromOnly")])
        transfers = make_to_transfers_df(spark, [(2, 100, 60, 9, 200, 55)])
        assert self._tags(get_admittedStays(stays, transfers)) == {"matchesFromOnly"}

    def test_no_transfers_keeps_everything(self, spark):
        from cms.stays import get_admittedStays
        stays = make_admitted_stays_df(spark, [(1, 100, 50, "a"), (2, 100, 60, "b")])
        transfers = make_to_transfers_df(spark, [])
        assert self._tags(get_admittedStays(stays, transfers)) == {"a", "b"}

    def test_duplicate_transfer_rows_drop_once(self, spark):
        from cms.stays import get_admittedStays
        # The same to-admission appearing on multiple transfer rows still drops the one stay
        # and leaves the rest intact (distinct() + left_anti).
        stays = make_admitted_stays_df(spark, [(2, 100, 60, "drop"), (1, 100, 50, "keep")])
        transfers = make_to_transfers_df(spark, [
            (2, 100, 60, 9, 200, 55),
            (2, 100, 60, 8, 300, 58),
        ])
        assert self._tags(get_admittedStays(stays, transfers)) == {"keep"}

    def test_input_columns_preserved(self, spark):
        from cms.stays import get_admittedStays
        stays = make_admitted_stays_df(spark, [(1, 100, 50, "keep")])
        transfers = make_to_transfers_df(spark, [(2, 100, 60, 9, 200, 55)])
        out = get_admittedStays(stays, transfers)
        assert set(out.columns) == {"DSYSRTKY", "ORGNPINM", "ADMSN_DT_DAY", "tag"}


# ============================================================
# drop_unused_columns: removes raw CMS base columns and intermediate
# enricher columns, plus the stay source/destination arrays
# (otherStays / otherStaysOnAdmission / otherStaysOnAdmissionPrev /
# otherStaysOnThru / otherStaysOnThruNext) once
# add_source_and_destination_info has derived admissionSource /
# admissionSourceLag / thruDestination / thruDestinationLag from them. drop() is name-based and ignores absent
# columns, so the same function is safe on base claims or on stays,
# regardless of which columns a given pipeline created.
# ============================================================

def _drop_test_df(spark):
    """One-row DF mixing columns drop_unused_columns must remove with columns
    it must keep. Column types are illustrative only -- drop() is by name."""
    from pyspark.sql.types import ArrayType
    schema = StructType([
        # kept: identity + enricher outputs downstream code still needs
        StructField("DSYSRTKY", IntegerType()),
        StructField("ORGNPINM", StringType()),
        StructField("admissionSource", StringType()),
        StructField("thruDestination", StringType()),
        StructField("ed", IntegerType()),
        StructField("anyStroke", IntegerType()),
        # dropped: raw CMS base columns
        StructField("ICD_DGNS_CD1", StringType()),
        StructField("CLM_POA_IND_SW1", StringType()),
        StructField("ICD_PRCDR_CD1", StringType()),
        StructField("PRCDR_DT1", StringType()),
        StructField("RFR_PHYSN_NPI", StringType()),
        # dropped: intermediate enricher columns
        StructField("prcdrCodeAll", ArrayType(StringType())),
        StructField("dgnsCodeAll", ArrayType(StringType())),
        StructField("ishStrokeDgns", IntegerType()),
        StructField("tpaPrcdr", IntegerType()),
        StructField("losDays", ArrayType(IntegerType())),
        # dropped: stay source/destination arrays (the focus of this change)
        StructField("otherStays", ArrayType(StringType())),
        StructField("otherStaysOnAdmission", ArrayType(StringType())),
        StructField("otherStaysOnAdmissionPrev", ArrayType(StringType())),
        StructField("otherStaysOnThru", ArrayType(StringType())),
        StructField("otherStaysOnThruNext", ArrayType(StringType())),
    ])
    row = {f.name: None for f in schema.fields}
    return spark.createDataFrame([row], schema=schema)


class TestDropUnusedColumns:

    _KEEP = {"DSYSRTKY", "ORGNPINM", "admissionSource", "thruDestination", "ed", "anyStroke"}
    _DROP = {"ICD_DGNS_CD1", "CLM_POA_IND_SW1", "ICD_PRCDR_CD1", "PRCDR_DT1", "RFR_PHYSN_NPI",
             "prcdrCodeAll", "dgnsCodeAll", "ishStrokeDgns", "tpaPrcdr", "losDays",
             "otherStays", "otherStaysOnAdmission", "otherStaysOnAdmissionPrev",
             "otherStaysOnThru", "otherStaysOnThruNext"}

    def test_drops_unused_and_keeps_the_rest(self, spark):
        from cms.stays import drop_unused_columns
        out = drop_unused_columns(_drop_test_df(spark))
        assert self._DROP.isdisjoint(out.columns)
        assert set(out.columns) == self._KEEP

    def test_drops_the_otherStays_arrays(self, spark):
        # The reason drop_unused_columns moved to stays.py: these arrays are
        # dead weight once admissionSource/thruDestination exist, and surface as
        # arrow_list columns in R if they reach the written transfers parquet.
        from cms.stays import drop_unused_columns
        out = drop_unused_columns(_drop_test_df(spark))
        for col in ("otherStays", "otherStaysOnAdmission", "otherStaysOnAdmissionPrev",
                    "otherStaysOnThru", "otherStaysOnThruNext"):
            assert col not in out.columns

    def test_drops_every_index_of_the_generated_families(self, spark):
        # ICD_DGNS_CD/CLM_POA_IND_SW/ICD_PRCDR_CD/PRCDR_DT are generated 1..25;
        # confirm every index is dropped, not just the first one.
        from cms.stays import drop_unused_columns
        cols = ([f"ICD_DGNS_CD{i}" for i in range(1, 26)] +
                [f"CLM_POA_IND_SW{i}" for i in range(1, 26)] +
                [f"ICD_PRCDR_CD{i}" for i in range(1, 26)] +
                [f"PRCDR_DT{i}" for i in range(1, 26)] + ["DSYSRTKY"])
        schema = StructType([StructField(c, StringType()) for c in cols])
        df = spark.createDataFrame([{c: None for c in cols}], schema=schema)
        out = drop_unused_columns(df)
        assert out.columns == ["DSYSRTKY"]

    def test_ignores_absent_columns(self, spark):
        # drop() is name-based and ignores names a pipeline never created; the
        # single-late-call design relies on this (a stays DF carries the
        # otherStays arrays but not, say, every raw base column).
        from cms.stays import drop_unused_columns
        schema = StructType([StructField("DSYSRTKY", IntegerType()),
                             StructField("admissionSource", StringType())])
        df = spark.createDataFrame([{"DSYSRTKY": 1, "admissionSource": "home"}], schema=schema)
        out = drop_unused_columns(df)
        assert set(out.columns) == {"DSYSRTKY", "admissionSource"}


# ============================================================
# Tests for add_providerHrrVIProportion
# ============================================================

class TestAddProviderHrrVIProportion:

    def _run(self, spark, rows):
        from cms.stays import add_providerHrrVIProportion
        df = spark.createDataFrame(rows, "CLAIMNO int, ORGNPINM string, providerHrr int, THRU_DT_YEAR int, providerIsVI int")
        return {r["CLAIMNO"]: r["providerHrrVIProportion"] for r in add_providerHrrVIProportion(df).collect()}

    def test_counts_hospitals_not_stays(self, spark):
        # hospital A (VI) has 3 stays, hospital B (not VI) has 1 -> 1 of 2 hospitals
        out = self._run(spark, [(1, "A", 301, 2019, 1), (2, "A", 301, 2019, 1), (3, "A", 301, 2019, 1), (4, "B", 301, 2019, 0)])
        assert all(v == 0.5 for v in out.values())

    def test_partition_independent_per_hrr_and_year(self, spark):
        out = self._run(spark, [(1, "A", 301, 2019, 1), (2, "B", 301, 2020, 0), (3, "C", 302, 2019, 0)])
        assert out[1] == 1.0
        assert out[2] == 0.0
        assert out[3] == 0.0

    def test_unknown_vi_left_out(self, spark):
        out = self._run(spark, [(1, "A", 301, 2019, 1), (2, "B", 301, 2019, 0), (3, "C", 301, 2019, None)])
        assert all(v == 0.5 for v in out.values())

    def test_null_when_no_known_vi(self, spark):
        out = self._run(spark, [(1, "A", 301, 2019, None)])
        assert out[1] is None

    def test_null_hrr_is_null(self, spark):
        out = self._run(spark, [(1, "A", None, 2019, 1), (2, "B", None, 2019, 0), (3, "C", 301, 2019, 1)])
        assert out[1] is None
        assert out[2] is None
        assert out[3] == 1.0


# ============================================================
# add_comorbidity_info computes hospitalizationsIn12Months itself, so the
# comorbidity FFS gate is anchored like the prior hospitalizations.
# ============================================================

class TestAddComorbidityInfo:

    _DGNS_SCHEMA = StructType([StructField("DSYSRTKY", IntegerType(), True),
                               StructField("THRU_DT_DAY", IntegerType(), True)] +
                              [StructField(f"ICD_DGNS_CD{i}", StringType(), True) for i in range(1, 26)])
    _IP_SCHEMA = StructType(_DGNS_SCHEMA.fields + [StructField("shortTermInpatientOrganization", IntegerType(), True)])
    _STAYS_SCHEMA = StructType([StructField(c, IntegerType(), True) for c in
                                ("DSYSRTKY", "CLAIMNO", "THRU_DT_DAY", "THRU_DT_MONTH", "ffsFirstMonth")])

    def test_op_stays_anchor_on_through_date(self, spark):
        # op stays have no admission date: beneficiary 1 has 99 months of coverage before THRU_DT_MONTH,
        # beneficiary 2 only 5 -> NULL hospitalizationsIn12Months and NULL flags
        from utilities import icd10Day
        from cms.stays import add_comorbidity_info
        thru = icd10Day + 1000
        ip_df = spark.createDataFrame([{"DSYSRTKY": b, "THRU_DT_DAY": thru - 100, "ICD_DGNS_CD1": "I500",
                                        "shortTermInpatientOrganization": 1} for b in (1, 2)], schema=self._IP_SCHEMA)
        op_df = spark.createDataFrame([], schema=self._DGNS_SCHEMA)
        stays_df = spark.createDataFrame([(1, 1, thru, 100, 1), (2, 2, thru, 100, 95)], schema=self._STAYS_SCHEMA)
        r = {row["DSYSRTKY"]: row for row in add_comorbidity_info(stays_df, ip_df, op_df, claimType="op").collect()}
        assert r[1]["hospitalizationsIn12Months"] == 1
        assert r[1]["congestiveHeartFailure"] == 1
        assert r[2]["hospitalizationsIn12Months"] is None
        assert r[2]["congestiveHeartFailure"] is None

    def test_reads_only_short_term_acute_ip_claims(self, spark):
        # a CHF claim at a short term hospital and a COPD claim at a long term care (or rehab, psychiatric,
        # children's) hospital: only the first is a hospitalization and only its dgns count
        from utilities import icd10Day
        from cms.stays import add_comorbidity_info
        thru = icd10Day + 1000
        ip_df = spark.createDataFrame([{"DSYSRTKY": 1, "THRU_DT_DAY": thru - 100, "ICD_DGNS_CD1": "I500",
                                        "shortTermInpatientOrganization": 1},
                                       {"DSYSRTKY": 1, "THRU_DT_DAY": thru - 50, "ICD_DGNS_CD1": "J449",
                                        "shortTermInpatientOrganization": 0}], schema=self._IP_SCHEMA)
        op_df = spark.createDataFrame([], schema=self._DGNS_SCHEMA)
        stays_df = spark.createDataFrame([(1, 1, thru, 100, 1)], schema=self._STAYS_SCHEMA)
        r = add_comorbidity_info(stays_df, ip_df, op_df, claimType="op").first()
        assert (r["hospitalizationsIn12Months"], r["congestiveHeartFailure"], r["chronicPulmonary"]) == (1, 1, 0)

    def test_rerun_raises(self, spark):
        from utilities import icd10Day
        from cms.stays import add_comorbidity_info
        thru = icd10Day + 1000
        ip_df = spark.createDataFrame([{"DSYSRTKY": 1, "THRU_DT_DAY": thru - 100, "ICD_DGNS_CD1": "I500",
                                        "shortTermInpatientOrganization": 1}], schema=self._IP_SCHEMA)
        op_df = spark.createDataFrame([], schema=self._DGNS_SCHEMA)
        stays_df = spark.createDataFrame([(1, 1, thru, 100, 1)], schema=self._STAYS_SCHEMA)
        stays_df = add_comorbidity_info(stays_df, ip_df, op_df, claimType="op")
        with pytest.raises(ValueError, match="already has"):
            add_comorbidity_info(stays_df, ip_df, op_df, claimType="op")

    _IP_STAYS_SCHEMA = StructType([StructField(c, IntegerType(), True) for c in
                                   ("DSYSRTKY", "CLAIMNO", "ADMSN_DT_DAY", "ADMSN_DT_MONTH", "THRU_DT_DAY",
                                    "ffsFirstMonth", "principalFrom")])

    def _ip_inputs(self, spark):
        # an ip stay admitted 10 days before its through date; inpatient principals of MI 3 days, CHF 2 days and
        # stroke 0 days before it, principalFrom 2 days before it
        from utilities import icd10Day
        thru = icd10Day + 1000
        ip_df = spark.createDataFrame([{"DSYSRTKY": 1, "THRU_DT_DAY": thru - d, "ICD_DGNS_CD1": code,
                                        "shortTermInpatientOrganization": 1}
                                       for d, code in [(3, "I210"), (2, "I500"), (0, "I639")]], schema=self._IP_SCHEMA)
        op_df = spark.createDataFrame([], schema=self._DGNS_SCHEMA)
        stays_df = spark.createDataFrame([(1, 1, thru - 10, 100, thru, 1, thru - 2)], schema=self._IP_STAYS_SCHEMA)
        return stays_df, ip_df, op_df

    def test_principal_from_day_excludes_the_principals_from_it_on(self, spark):
        from cms.stays import add_comorbidity_info
        stays_df, ip_df, op_df = self._ip_inputs(spark)
        default = add_comorbidity_info(stays_df, ip_df, op_df).first()
        assert (default["myocardialInfraction"], default["congestiveHeartFailure"], default["cerebrovascular"]) == (1, 1, 0)
        ranged = add_comorbidity_info(stays_df, ip_df, op_df, principalFromDay="principalFrom").collect()
        assert len(ranged) == 1
        assert (ranged[0]["myocardialInfraction"], ranged[0]["congestiveHeartFailure"], ranged[0]["cerebrovascular"]) == (1, 0, 0)

    def test_principal_from_day_on_op_raises(self, spark):
        from cms.stays import add_comorbidity_info
        stays_df, ip_df, op_df = self._ip_inputs(spark)
        stays_df = stays_df.withColumnRenamed("ADMSN_DT_MONTH", "THRU_DT_MONTH")
        with pytest.raises(ValueError, match="principalFromDay"):
            add_comorbidity_info(stays_df, ip_df, op_df, claimType="op", principalFromDay="principalFrom")


# ============================================================
# The cut-offs, filters, windows and day offsets the mutation run found untested
# ============================================================

def test_volume_groups_cut_the_hospitals_with_volume_at_their_terciles(spark):
    #the terciles of the hospitals above 0, 2 4 6 8, are 4 and 6, which fall on a hospital each; the hospitals with 0
    #stay out of the cut-offs
    rows = [(1, 100, 2020, 0), (2, 101, 2020, 0), (3, 102, 2020, 2), (4, 103, 2020, 4), (5, 104, 2020, 6), (6, 105, 2020, 8)]
    assert _volume_groups(spark, rows) == {1: 0, 2: 0, 3: 1, 4: 1, 5: 2, 6: 3}

@pytest.mark.parametrize("function, flag", [("get_transferFromDifferentFacilityStays", "transferFromDifferentFacility"),
                                            ("get_transferToInStays", "transferToIn")])
def test_transfer_stays_keep_the_flagged_stays(spark, function, flag):
    import cms.stays as staysF
    df = spark.createDataFrame([(1, 1), (2, 0), (3, None)], f"CLAIMNO int, {flag} int")
    out = getattr(staysF, function)(df)
    assert [r["CLAIMNO"] for r in out.collect()] == [1] and flag not in out.columns

def test_age65PlusStays_keeps_65_and_over(spark):
    from cms.stays import get_age65PlusStays
    df = spark.createDataFrame([(1, 64), (2, 65), (3, 66), (4, None)], "CLAIMNO int, mbsfAge int")
    assert sorted(r["CLAIMNO"] for r in get_age65PlusStays(df).collect()) == [2, 3]

def test_first_stay_counts_the_one_day_stays_of_that_beneficiary_and_day(spark):
    #beneficiary 1 has a one-day and a longer stay on their first day, and a one-day stay later; beneficiary 2 a one-day
    #stay on the same first day: neither of the others makes beneficiary 1's one-day stay ambiguous
    from cms.stays import add_first_stay_info
    rows = [_admsn_row(1, dsysrtky=1, admsn_dt=20200115, thru_dt=20200115),
            _admsn_row(2, dsysrtky=1, admsn_dt=20200115, thru_dt=20200118),
            _admsn_row(3, dsysrtky=2, admsn_dt=20200115, thru_dt=20200115),
            _admsn_row(4, dsysrtky=1, admsn_dt=20200301, thru_dt=20200301)]
    df = add_first_stay_info(_run_first_stay_pipeline(spark, rows))
    assert {r["CLAIMNO"]: r["firstStay"] for r in df.collect()} == {1: 1, 2: 0, 3: 1, 4: 0}

def test_other_stays_index_an_ip_claim_under_one_label(spark):
    from cms.stays import get_otherStays
    rows = [_ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200101, thru_dt=20200105, rehab_taxonomy=1),
            _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=20200201, thru_dt=20200205, ltc=1),
            _ip_src_dest_row(30, dsysrtky=1, orgnpinm=300, admsn_dt=20200301, thru_dt=20200305)]
    index = get_otherStays(_build_cmsDFS(spark, ip_rows=rows)).first()["otherStays"]
    assert sorted(s["claimType"] for s in index) == ["ipLtc", "ipOther", "ipRehab"]

def _source_and_destination(spark, probe, others, claimType="ip"):
    '''(admissionSource, admissionSourceLag, thruDestination, thruDestinationLag) of the probe stay.'''
    from cms.stays import add_source_and_destination_info
    if claimType == "op":
        (staysDF, cmsDFS) = (_op_staysDF_from(spark, [probe]), _build_cmsDFS(spark, ip_rows=others))
    else:
        (staysDF, cmsDFS) = (_ip_staysDF_from(spark, [probe]), _build_cmsDFS(spark, ip_rows=[probe] + others))
    r = add_source_and_destination_info(staysDF, cmsDFS, claimType=claimType).first()
    return (r["admissionSource"], r["admissionSourceLag"], r["thruDestination"], r["thruDestinationLag"])

#neighbouring stays of 2 or 3 days, so the day 2 away from the boundary is outside them: each tests one offset of 1
_oneDay = _ip_src_dest_row(10, dsysrtky=1, orgnpinm=100, admsn_dt=20200115, thru_dt=20200115)
_opVisit = _op_src_dest_row(10, dsysrtky=1, orgnpinm=100, thru_dt=20200115)
def _neighbour(admission, through):
    return _ip_src_dest_row(20, dsysrtky=1, orgnpinm=200, admsn_dt=admission, thru_dt=through)

@pytest.mark.parametrize("probe, neighbour, claimType, expected", [
    #a one-day stay inside a stay running from the day before to the day after: both its source and destination
    (_oneDay, (20200114, 20200116), "ip", ("ipOther", 0, "ipOther", 0)),
    #a stay starting that day and ending the next is where the patient went, not where they came from
    (_oneDay, (20200115, 20200116), "ip", ("home", None, "ipOther", 0)),
    #a stay from the day before ending that day is where the patient came from, not where they went
    (_oneDay, (20200114, 20200115), "ip", ("ipOther", 0, "home", None)),
    #an op visit: a stay from the day before to the visit is its source only, one from the day before to the day after
    #both, at lag 0, and one of a day starting the day after its destination at lag 1
    (_opVisit, (20200114, 20200115), "op", ("ipOther", 0, "home", None)),
    (_opVisit, (20200114, 20200116), "op", ("ipOther", 0, "ipOther", 0)),
    (_opVisit, (20200116, 20200116), "op", ("home", None, "ipOther", 1))],
    ids=["oneDayInside", "oneDayWentThere", "oneDayCameFrom", "opCameFrom", "opInside", "opNextDay"])
def test_source_and_destination_look_one_day_out(spark, probe, neighbour, claimType, expected):
    assert _source_and_destination(spark, probe, [_neighbour(*neighbour)], claimType) == expected


# ============================================================
# get_hhaPeriods: the home health periods of care built from the visit lines
# ============================================================

def _day(yyyymmdd):
    '''The day number of a yyyymmdd int, as THRU_DT_DAY counts it.'''
    import datetime
    from utilities import daysInYearsPriorDict
    d = datetime.date(yyyymmdd // 10000, yyyymmdd // 100 % 100, yyyymmdd % 100)
    return daysInYearsPriorDict[d.year] + d.timetuple().tm_yday

def _hha_periods(spark, claims, lines, ip=(), snf=(), hosp=(), maxGap=14):
    '''get_hhaPeriods on claims (beneficiary, claim, through, STUS_CD), visit lines (beneficiary, claim, through,
    REV_CNTR, REV_DT) and the ip, snf and hospice admissions (beneficiary, yyyymmdd); the periods as sorted
    (beneficiary, first day, last day, visit days) with the dates as yyyymmdd.'''
    import datetime
    from cms.stays import get_hhaPeriods
    hha = spark.createDataFrame([(b, c, t, _day(t), s) for b, c, t, s in claims],
                                "DSYSRTKY int, CLAIMNO int, THRU_DT int, THRU_DT_DAY int, STUS_CD int")
    revenue = spark.createDataFrame(list(lines), "DSYSRTKY int, CLAIMNO int, THRU_DT int, REV_CNTR int, REV_DT int")
    admissions = lambda rows: spark.createDataFrame([(b, _day(d)) for b, d in rows], "DSYSRTKY int, ADMSN_DT_DAY int")
    out = get_hhaPeriods({"hhaBase": hha, "hhaRevenue": revenue, "ipBase": admissions(ip), "snfBase": admissions(snf),
                          "hospBase": admissions(hosp)}, maxGap=maxGap)
    dates = [datetime.date(2019, 1, 1) + datetime.timedelta(i) for i in range(365)]
    days = {_day(int(d.strftime("%Y%m%d"))): int(d.strftime("%Y%m%d")) for d in dates}
    return sorted((r["DSYSRTKY"], days[r["ADMSN_DT_DAY"]], days[r["THRU_DT_DAY"]], [days[v] for v in r["hhaVisitDays"]])
                  for r in out.collect())

def _visits(beneficiary, claim, through, *dates, code=551):
    return [(beneficiary, claim, through, code, d) for d in dates]

def test_hha_periods_columns(spark):
    from cms.stays import get_hhaPeriods
    empty = lambda schema: spark.createDataFrame([], schema)
    out = get_hhaPeriods({"hhaBase": empty("DSYSRTKY int, CLAIMNO int, THRU_DT int, THRU_DT_DAY int, STUS_CD int"),
                          "hhaRevenue": empty("DSYSRTKY int, CLAIMNO int, THRU_DT int, REV_CNTR int, REV_DT int"),
                          **{k: empty("DSYSRTKY int, ADMSN_DT_DAY int") for k in ("ipBase", "snfBase", "hospBase")}})
    assert out.columns == ["DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY", "hhaVisitDays"]

def test_hha_visits_at_most_maxGap_days_apart_are_one_period(spark):
    #14 days from 1 to 15 March join, 15 days from 15 to 30 March do not
    claims = [(1, 1, 20190331, 1)]
    lines = _visits(1, 1, 20190331, 20190301, 20190315, 20190330)
    assert _hha_periods(spark, claims, lines) == [(1, 20190301, 20190315, [20190301, 20190315]),
                                                 (1, 20190330, 20190330, [20190330])]
    assert _hha_periods(spark, claims, lines, maxGap=15) == [(1, 20190301, 20190330, [20190301, 20190315, 20190330])]

def test_hha_periods_join_claims_and_agencies(spark):
    #two agencies' claims over the same days, a visit day on both counted once, and a claim following within 14 days
    claims = [(1, 1, 20190320, 1), (1, 2, 20190325, 1), (1, 3, 20190415, 1)]
    lines = (_visits(1, 1, 20190320, 20190301, 20190310) + _visits(1, 2, 20190325, 20190310, 20190324) +
             _visits(1, 3, 20190415, 20190407))
    assert _hha_periods(spark, claims, lines) == [(1, 20190301, 20190407, [20190301, 20190310, 20190324, 20190407])]

def test_hha_periods_of_each_beneficiary_apart(spark):
    claims = [(1, 1, 20190320, 1), (2, 1, 20190320, 1)]
    lines = _visits(1, 1, 20190320, 20190301) + _visits(2, 1, 20190320, 20190305)
    assert _hha_periods(spark, claims, lines) == [(1, 20190301, 20190301, [20190301]), (2, 20190305, 20190305, [20190305])]

def test_hha_only_visit_lines_count(spark):
    #042x-044x and 055x-057x are visits, the codes next to them and the HIPPS line 0023 are not
    claims = [(1, 1, 20190331, 1)]
    visits = {420: 20190302, 449: 20190304, 550: 20190306, 579: 20190308}
    others = {419: 20190303, 450: 20190305, 549: 20190307, 580: 20190309, 23: 20190301}
    lines = [(1, 1, 20190331, code, d) for code, d in {**visits, **others}.items()]
    assert _hha_periods(spark, claims, lines) == [(1, 20190302, 20190308, sorted(visits.values()))]

def test_hha_visit_after_its_claims_through_is_left_out(spark):
    claims = [(1, 1, 20190310, 1)]
    lines = _visits(1, 1, 20190310, 20190301, 20190310, 20190311)
    assert _hha_periods(spark, claims, lines) == [(1, 20190301, 20190310, [20190301, 20190310])]

def test_hha_lines_without_a_claim_or_a_date_give_no_period(spark):
    #a claim the base dropped (eg not FFS) keeps none of its visits; a line with no date, or none a date, dates nothing
    claims = [(1, 1, 20190310, 1)]
    lines = _visits(2, 2, 20190310, 20190301) + _visits(1, 1, 20190310, None, 2019030)
    assert _hha_periods(spark, claims, lines) == []

@pytest.mark.parametrize("part", ["ip", "snf", "hosp"])
def test_hha_admission_between_visits_splits_the_period(spark, part):
    claims = [(1, 1, 20190331, 1)]
    lines = _visits(1, 1, 20190331, 20190301, 20190306)
    assert _hha_periods(spark, claims, lines, **{part: [(1, 20190303)]}) == [(1, 20190301, 20190301, [20190301]),
                                                                            (1, 20190306, 20190306, [20190306])]

def test_hha_admission_on_a_visit_day_follows_the_visit(spark):
    #the visit of the admission day ends the period before; an admission before the first visit, or another
    #beneficiary's, splits nothing
    claims = [(1, 1, 20190331, 1)]
    lines = _visits(1, 1, 20190331, 20190301, 20190306, 20190310)
    assert _hha_periods(spark, claims, lines, ip=[(1, 20190306), (1, 20190220), (2, 20190308)]) == [
        (1, 20190301, 20190306, [20190301, 20190306]), (1, 20190310, 20190310, [20190310])]

def test_hha_still_a_patient_claim_reaches_its_through_date(spark):
    #last visit 10 March, through 20 March: the next visit, 2 April, is 23 days after the last visit but 13 after
    #through, so a status 30 claim joins it and a discharged one does not
    lines = _visits(1, 1, 20190320, 20190301, 20190310) + _visits(1, 2, 20190430, 20190402)
    assert _hha_periods(spark, [(1, 1, 20190320, 30), (1, 2, 20190430, 1)], lines) == [
        (1, 20190301, 20190402, [20190301, 20190310, 20190402])]
    assert _hha_periods(spark, [(1, 1, 20190320, 1), (1, 2, 20190430, 1)], lines) == [
        (1, 20190301, 20190310, [20190301, 20190310]), (1, 20190402, 20190402, [20190402])]
    #with no claim after it, its period ends on through
    assert _hha_periods(spark, [(1, 1, 20190320, 30)], _visits(1, 1, 20190320, 20190301, 20190310)) == [
        (1, 20190301, 20190320, [20190301, 20190310])]

@pytest.mark.parametrize("admission, through", [(20190310, 20190310), (20190315, 20190310), (20190320, 20190310),
                                                (20190321, 20190320), (20190305, 20190320)],
                         ids=["onTheLastVisit", "betweenThem", "onThrough", "afterThrough", "beforeTheLastVisit"])
def test_hha_still_a_patient_claim_stops_at_an_admission(spark, admission, through):
    #an admission from the last visit's day (10 March) to through (20 March) means the patient left for the facility:
    #the care ends at the last visit; one after through, or before the last visit, leaves through
    claims = [(1, 1, 20190320, 30)]
    lines = _visits(1, 1, 20190320, 20190301, 20190310)
    periods = _hha_periods(spark, claims, lines, ip=[(1, admission)])
    assert periods[-1][2] == through
