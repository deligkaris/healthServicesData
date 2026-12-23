import pytest
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType


# ============================================================
# Helper to build minimal DataFrames for add_septicShockPoa
# ============================================================

def _septic_shock_poa_schema():
    return StructType([
        StructField("dgnsPoaCodeAll", ArrayType(StringType()), True),
    ])


def make_septic_shock_poa_df(spark, codes_lists):
    """Create a DataFrame with a single dgnsPoaCodeAll column.

    codes_lists: list of lists of strings (one entry per row).
    """
    rows = [{"dgnsPoaCodeAll": codes} for codes in codes_lists]
    return spark.createDataFrame(rows, schema=_septic_shock_poa_schema())


# ============================================================
# Helper to build DataFrames with CLM_POA_IND_SW1..25 columns
# ============================================================

def _poa_code_schema():
    return StructType([
        StructField(f"CLM_POA_IND_SW{i}", StringType(), True) for i in range(1, 26)
    ])


def make_poa_df(spark, rows_codes):
    """Create a DataFrame with 25 CLM_POA_IND_SW columns.

    rows_codes: list of lists; each inner list has up to 25 POA values
    (shorter lists are padded with None to length 25).
    """
    rows = []
    for codes in rows_codes:
        padded = list(codes) + [None] * (25 - len(codes))
        rows.append({f"CLM_POA_IND_SW{i+1}": padded[i] for i in range(25)})
    return spark.createDataFrame(rows, schema=_poa_code_schema())


# ============================================================
# Tests for add_septicShockPoa
# ============================================================

class TestAddSepticShockPoa:

    def test_r6521_present_returns_1(self, spark):
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [["R6521"]])
        result = add_septicShockPoa(df).collect()[0]
        assert result["septicShockPoa"] == 1

    def test_r6521_with_other_codes_returns_1(self, spark):
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [["I10", "R6521", "E119"]])
        result = add_septicShockPoa(df).collect()[0]
        assert result["septicShockPoa"] == 1

    def test_no_r6521_returns_0(self, spark):
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [["I10", "E119", "J189"]])
        result = add_septicShockPoa(df).collect()[0]
        assert result["septicShockPoa"] == 0

    def test_empty_array_returns_0(self, spark):
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [[]])
        result = add_septicShockPoa(df).collect()[0]
        assert result["septicShockPoa"] == 0

    def test_similar_but_different_code_returns_0(self, spark):
        # R65.20 (severe sepsis without septic shock) is NOT R6521 (with septic shock)
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [["R6520", "R65"]])
        result = add_septicShockPoa(df).collect()[0]
        assert result["septicShockPoa"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_septicShockPoa
        df = make_septic_shock_poa_df(spark, [
            ["R6521"],
            ["I10"],
            ["A419", "R6521"],
            [],
        ])
        results = [r["septicShockPoa"] for r in add_septicShockPoa(df).collect()]
        assert results == [1, 0, 1, 0]


# ============================================================
# Tests for add_poaCodeAll
# ============================================================

class TestAddPoaCodeAll:

    def test_column_added(self, spark):
        from cms.base import add_poaCodeAll
        df = make_poa_df(spark, [["Y"] * 25])
        result_df = add_poaCodeAll(df)
        assert "poaCodeAll" in result_df.columns

    def test_array_length_is_25(self, spark):
        from cms.base import add_poaCodeAll
        df = make_poa_df(spark, [["Y"] * 25])
        result = add_poaCodeAll(df).collect()[0]
        assert len(result["poaCodeAll"]) == 25

    def test_preserves_order(self, spark):
        from cms.base import add_poaCodeAll
        codes = [str(i % 10) for i in range(1, 26)]  # distinct, ordered values
        df = make_poa_df(spark, [codes])
        result = add_poaCodeAll(df).collect()[0]
        assert result["poaCodeAll"] == codes

    def test_mixed_flags(self, spark):
        from cms.base import add_poaCodeAll
        codes = ["Y", "N", "U", "W", "1"] + [None] * 20
        df = make_poa_df(spark, [codes])
        result = add_poaCodeAll(df).collect()[0]
        assert result["poaCodeAll"][:5] == ["Y", "N", "U", "W", "1"]
        assert all(v is None for v in result["poaCodeAll"][5:])

    def test_all_nulls(self, spark):
        from cms.base import add_poaCodeAll
        df = make_poa_df(spark, [[]])  # all 25 columns are None
        result = add_poaCodeAll(df).collect()[0]
        assert result["poaCodeAll"] == [None] * 25

    def test_does_not_drop_input_columns(self, spark):
        from cms.base import add_poaCodeAll
        df = make_poa_df(spark, [["Y"] * 25])
        result_df = add_poaCodeAll(df)
        for i in range(1, 26):
            assert f"CLM_POA_IND_SW{i}" in result_df.columns

    def test_multiple_rows(self, spark):
        from cms.base import add_poaCodeAll
        df = make_poa_df(spark, [
            ["Y"] * 25,
            ["N"] * 25,
            ["Y", "N", "U"] + [None] * 22,
        ])
        rows = add_poaCodeAll(df).collect()
        assert rows[0]["poaCodeAll"] == ["Y"] * 25
        assert rows[1]["poaCodeAll"] == ["N"] * 25
        assert rows[2]["poaCodeAll"][:3] == ["Y", "N", "U"]
        assert all(v is None for v in rows[2]["poaCodeAll"][3:])


# ============================================================
# Helper to build DataFrames with dgnsCodeAll + poaCodeAll
# ============================================================

def _dgns_poa_schema():
    return StructType([
        StructField("dgnsCodeAll", ArrayType(StringType()), True),
        StructField("poaCodeAll", ArrayType(StringType()), True),
    ])


def make_dgns_poa_df(spark, rows):
    """Create a DataFrame with dgnsCodeAll and poaCodeAll array columns.

    rows: list of (dgns_codes, poa_flags) tuples.
    """
    data = [{"dgnsCodeAll": dgns, "poaCodeAll": poa} for dgns, poa in rows]
    return spark.createDataFrame(data, schema=_dgns_poa_schema())


# ============================================================
# Tests for add_dgnsPoaCodeAll
# ============================================================

class TestAddDgnsPoaCodeAll:

    def test_all_y_keeps_all_codes(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [(["I10", "E119", "J189"], ["Y", "Y", "Y"])])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == ["I10", "E119", "J189"]

    def test_all_n_returns_empty(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [(["I10", "E119", "J189"], ["N", "N", "N"])])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == []

    def test_mixed_keeps_only_y(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [
            (["I10", "E119", "J189", "R6521"], ["Y", "N", "Y", "N"])
        ])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == ["I10", "J189"]

    def test_non_y_flags_excluded(self, spark):
        # Only 'Y' should pass the filter; U, W, 1, N, None should be excluded.
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [
            (["A", "B", "C", "D", "E", "F"], ["Y", "N", "U", "W", "1", None])
        ])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == ["A"]

    def test_empty_arrays(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [([], [])])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == []

    def test_preserves_order(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [
            (["Z01", "A41", "I63", "R6521", "G20"],
             ["Y",   "N",   "Y",   "Y",      "N"])
        ])
        result = add_dgnsPoaCodeAll(df).collect()[0]
        assert result["dgnsPoaCodeAll"] == ["Z01", "I63", "R6521"]

    def test_drops_intermediate_struct_column(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [(["I10"], ["Y"])])
        result_df = add_dgnsPoaCodeAll(df)
        assert "dgnsPoaCodeStruct" not in result_df.columns

    def test_multiple_rows(self, spark):
        from cms.base import add_dgnsPoaCodeAll
        df = make_dgns_poa_df(spark, [
            (["I10", "E119"], ["Y", "Y"]),
            (["I10", "E119"], ["N", "N"]),
            (["A", "B", "C"], ["Y", "N", "Y"]),
        ])
        results = [r["dgnsPoaCodeAll"] for r in add_dgnsPoaCodeAll(df).collect()]
        assert results == [["I10", "E119"], [], ["A", "C"]]


# ============================================================
# Helper to build DataFrames with STUS_CD column
# ============================================================

def _stus_cd_schema():
    return StructType([StructField("STUS_CD", IntegerType(), True)])


def make_stus_cd_df(spark, codes):
    rows = [{"STUS_CD": c} for c in codes]
    return spark.createDataFrame(rows, schema=_stus_cd_schema())


# ============================================================
# Tests for add_diedInVisit
# ============================================================

class TestAddDiedInVisit:

    def test_stus_cd_20_returns_1(self, spark):
        from cms.base import add_diedInVisit
        df = make_stus_cd_df(spark, [20])
        result = add_diedInVisit(df).collect()[0]
        assert result["diedInVisit"] == 1

    def test_stus_cd_1_returns_0(self, spark):
        # 01 = discharged to home/self care
        from cms.base import add_diedInVisit
        df = make_stus_cd_df(spark, [1])
        result = add_diedInVisit(df).collect()[0]
        assert result["diedInVisit"] == 0

    def test_stus_cd_null_returns_null(self, spark):
        from cms.base import add_diedInVisit
        df = make_stus_cd_df(spark, [None])
        result = add_diedInVisit(df).collect()[0]
        assert result["diedInVisit"] is None

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_diedInVisit
        df = make_stus_cd_df(spark, [20, 1, 3, 20, 30, None])
        results = [r["diedInVisit"] for r in add_diedInVisit(df).collect()]
        assert results == [1, 0, 0, 1, 0, None]


# ============================================================
# Helpers to build DataFrames with acute-organ-failure flag columns
# ============================================================

AOF_COMPONENTS = [
    "shock",
    "acuteRespiratoryFailure",
    "acuteNeurologicalFailure",
    "coagulopathy",
    "acuteHepaticInjuryFailure",
    "acuteRenalInjuryFailure",
    "acidosis",
]


def _aof_schema(suffix=""):
    return StructType([
        StructField(c + suffix, IntegerType(), True) for c in AOF_COMPONENTS
    ])


def make_aof_df(spark, rows, suffix=""):
    """rows: list of dicts mapping component name (without suffix) -> 0/1.

    Missing components default to 0.
    """
    data = []
    for r in rows:
        data.append({c + suffix: r.get(c, 0) for c in AOF_COMPONENTS})
    return spark.createDataFrame(data, schema=_aof_schema(suffix))


# ============================================================
# Tests for add_acuteOrganFailure
# ============================================================

class TestAddAcuteOrganFailure:

    def test_all_zero_returns_0(self, spark):
        from cms.base import add_acuteOrganFailure
        df = make_aof_df(spark, [{}])  # all components default to 0
        result = add_acuteOrganFailure(df).collect()[0]
        assert result["acuteOrganFailure"] == 0

    def test_all_one_returns_1(self, spark):
        from cms.base import add_acuteOrganFailure
        df = make_aof_df(spark, [{c: 1 for c in AOF_COMPONENTS}])
        result = add_acuteOrganFailure(df).collect()[0]
        assert result["acuteOrganFailure"] == 1

    @pytest.mark.parametrize("component", AOF_COMPONENTS)
    def test_single_component_set_returns_1(self, spark, component):
        from cms.base import add_acuteOrganFailure
        df = make_aof_df(spark, [{component: 1}])
        result = add_acuteOrganFailure(df).collect()[0]
        assert result["acuteOrganFailure"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteOrganFailure
        df = make_aof_df(spark, [
            {},                                 # all zero -> 0
            {"shock": 1},                       # one set -> 1
            {"acidosis": 1, "coagulopathy": 1}, # two set -> 1
        ])
        results = [r["acuteOrganFailure"] for r in add_acuteOrganFailure(df).collect()]
        assert results == [0, 1, 1]


# ============================================================
# Tests for add_acuteOrganFailurePoa
# ============================================================

class TestAddAcuteOrganFailurePoa:

    def test_all_zero_returns_0(self, spark):
        from cms.base import add_acuteOrganFailurePoa
        df = make_aof_df(spark, [{}], suffix="Poa")
        result = add_acuteOrganFailurePoa(df).collect()[0]
        assert result["acuteOrganFailurePoa"] == 0

    def test_all_one_returns_1(self, spark):
        from cms.base import add_acuteOrganFailurePoa
        df = make_aof_df(spark, [{c: 1 for c in AOF_COMPONENTS}], suffix="Poa")
        result = add_acuteOrganFailurePoa(df).collect()[0]
        assert result["acuteOrganFailurePoa"] == 1

    @pytest.mark.parametrize("component", AOF_COMPONENTS)
    def test_single_component_set_returns_1(self, spark, component):
        from cms.base import add_acuteOrganFailurePoa
        df = make_aof_df(spark, [{component: 1}], suffix="Poa")
        result = add_acuteOrganFailurePoa(df).collect()[0]
        assert result["acuteOrganFailurePoa"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteOrganFailurePoa
        df = make_aof_df(spark, [
            {},
            {"shock": 1},
            {"acidosis": 1, "coagulopathy": 1},
        ], suffix="Poa")
        results = [r["acuteOrganFailurePoa"] for r in add_acuteOrganFailurePoa(df).collect()]
        assert results == [0, 1, 1]


# ============================================================
# Helper to build DataFrames with a shockDgns column
# ============================================================

def _shock_dgns_schema():
    return StructType([StructField("shockDgns", IntegerType(), True)])


def make_shock_dgns_df(spark, values):
    rows = [{"shockDgns": v} for v in values]
    return spark.createDataFrame(rows, schema=_shock_dgns_schema())


# ============================================================
# Tests for add_shock
# ============================================================

class TestAddShock:

    def test_shockDgns_1_returns_1(self, spark):
        from cms.base import add_shock
        df = make_shock_dgns_df(spark, [1])
        result = add_shock(df).collect()[0]
        assert result["shock"] == 1

    def test_shockDgns_0_returns_0(self, spark):
        from cms.base import add_shock
        df = make_shock_dgns_df(spark, [0])
        result = add_shock(df).collect()[0]
        assert result["shock"] == 0

    def test_shockDgns_null_returns_0(self, spark):
        # F.col("shockDgns")==1 yields NULL on NULL input, which falls into otherwise.
        from cms.base import add_shock
        df = make_shock_dgns_df(spark, [None])
        result = add_shock(df).collect()[0]
        assert result["shock"] == 0

    def test_multiple_rows(self, spark):
        from cms.base import add_shock
        df = make_shock_dgns_df(spark, [1, 0, 1, 0, None])
        results = [r["shock"] for r in add_shock(df).collect()]
        assert results == [1, 0, 1, 0, 0]


# ============================================================
# Helper to build DataFrames with a dgnsCodeAll column
# ============================================================

def _dgns_code_all_schema():
    return StructType([StructField("dgnsCodeAll", ArrayType(StringType()), True)])


def make_dgns_code_all_df(spark, codes_lists):
    rows = [{"dgnsCodeAll": codes} for codes in codes_lists]
    return spark.createDataFrame(rows, schema=_dgns_code_all_schema())


# ============================================================
# End-to-end tests for the shock pipeline (add_shockDgns + add_shock)
# ============================================================

SHOCK_CODES = ["R57", "I951", "I952", "I953", "I9589", "I959", "R031", "R6521"]


class TestShockPipeline:

    @pytest.mark.parametrize("code", SHOCK_CODES)
    def test_each_shock_code_alone_returns_1(self, spark, code):
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [[code]])
        result = add_shock(add_shockDgns(df)).collect()[0]
        assert result["shock"] == 1

    def test_shock_code_among_others_returns_1(self, spark):
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [["I10", "E119", "R6521", "J189"]])
        result = add_shock(add_shockDgns(df)).collect()[0]
        assert result["shock"] == 1

    def test_no_shock_code_returns_0(self, spark):
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [["I10", "E119", "J189"]])
        result = add_shock(add_shockDgns(df)).collect()[0]
        assert result["shock"] == 0

    def test_empty_dgns_returns_0(self, spark):
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [[]])
        result = add_shock(add_shockDgns(df)).collect()[0]
        assert result["shock"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes near the shock list but genuinely not matching: none start with R57
        # and none are among the exact codes I951/I952/I953/I9589/I959/R031/R6521.
        # I950 / I954 are I95 codes outside the list; R032 is not R031.
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [["I950", "I954", "I958", "R032", "R56"]])
        result = add_shock(add_shockDgns(df)).collect()[0]
        assert result["shock"] == 0

    def test_r57_family_codes_return_1(self, spark):
        # Prefix matching: every R57.x code (cardiogenic R570, hypovolemic R571,
        # other R578, unspecified R579) is shock, not just the bare "R57".
        from cms.base import add_shockDgns, add_shock
        for code in ["R570", "R571", "R578", "R579"]:
            df = make_dgns_code_all_df(spark, [[code]])
            result = add_shock(add_shockDgns(df)).collect()[0]
            assert result["shock"] == 1, code

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_shockDgns, add_shock
        df = make_dgns_code_all_df(spark, [
            ["R57"],                       # shock
            ["I10", "E119"],               # no shock
            ["J189", "R6521"],             # shock
            [],                            # no shock
            ["I951", "I952"],              # shock
        ])
        results = [r["shock"] for r in add_shock(add_shockDgns(df)).collect()]
        assert results == [1, 0, 1, 0, 1]


# ============================================================
# Tests for add_shockPoa
# ============================================================

class TestAddShockPoa:

    @pytest.mark.parametrize("code", SHOCK_CODES)
    def test_each_shock_code_alone_returns_1(self, spark, code):
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [[code]])
        result = add_shockPoa(df).collect()[0]
        assert result["shockPoa"] == 1

    def test_shock_code_among_others_returns_1(self, spark):
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [["I10", "E119", "I952", "J189"]])
        result = add_shockPoa(df).collect()[0]
        assert result["shockPoa"] == 1

    def test_no_shock_code_returns_0(self, spark):
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [["I10", "E119", "J189"]])
        result = add_shockPoa(df).collect()[0]
        assert result["shockPoa"] == 0

    def test_empty_array_returns_0(self, spark):
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [[]])
        result = add_shockPoa(df).collect()[0]
        assert result["shockPoa"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes near the shock list but genuinely not matching: none start with R57
        # and none are among the exact codes I951/I952/I953/I9589/I959/R031/R6521.
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [["I950", "I954", "I958", "R032", "R56"]])
        result = add_shockPoa(df).collect()[0]
        assert result["shockPoa"] == 0

    def test_r57_family_codes_return_1(self, spark):
        # Prefix matching: every R57.x code is shock present on admission.
        from cms.base import add_shockPoa
        for code in ["R570", "R571", "R578", "R579"]:
            df = make_septic_shock_poa_df(spark, [[code]])
            result = add_shockPoa(df).collect()[0]
            assert result["shockPoa"] == 1, code

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_shockPoa
        df = make_septic_shock_poa_df(spark, [
            ["R57"],
            ["I10", "E119"],
            ["J189", "R6521"],
            [],
            ["I951", "I952"],
        ])
        results = [r["shockPoa"] for r in add_shockPoa(df).collect()]
        assert results == [1, 0, 1, 0, 1]


# ============================================================
# Helper to build DataFrames with dgnsCodeAll + prcdrCodeAll
# ============================================================

def _dgns_prcdr_schema():
    return StructType([
        StructField("dgnsCodeAll", ArrayType(StringType()), True),
        StructField("prcdrCodeAll", ArrayType(StringType()), True),
    ])


def make_dgns_prcdr_df(spark, rows):
    """rows: list of (dgns_codes, prcdr_codes) tuples."""
    data = [{"dgnsCodeAll": d, "prcdrCodeAll": p} for d, p in rows]
    return spark.createDataFrame(data, schema=_dgns_prcdr_schema())


# ============================================================
# End-to-end tests for add_acuteRespiratoryFailure
# ============================================================

ARF_DGNS_CODES = ["J80", "J960", "J969", "R063", "R092", "R0600", "R0603", "R0609", "R0683", "R0689"]
ARF_PRCDR_CODES = ["5A1935Z", "5A1945Z", "5A1955Z"]


class TestAddAcuteRespiratoryFailure:

    @pytest.mark.parametrize("code", ARF_DGNS_CODES)
    def test_each_dgns_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [([code], [])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 1

    @pytest.mark.parametrize("code", ARF_PRCDR_CODES)
    def test_each_prcdr_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 1

    def test_dgns_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "J969"], ["00H00MZ"])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 1

    def test_prcdr_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "5A1945Z"])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 1

    def test_no_matching_codes_returns_0(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "J189"], ["00H00MZ"])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 0

    def test_empty_arrays_return_0(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # J81/J961/J968/R060 are not in the ARF dgns list; 5A1925Z is not in the prcdr list.
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [(["J81", "J961", "J968", "R060"], ["5A1925Z"])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 0

    def test_j960_j969_family_codes_return_1(self, spark):
        # Prefix matching: J960.x / J969.x children (e.g. acute respiratory failure
        # with hypoxia J9601) match, not just the bare J960 / J969. These codes are
        # NOT in the exact list, so only startswith catches them -- guards against a
        # regression to exact-only matching.
        from cms.base import add_acuteRespiratoryFailure
        for code in ["J9600", "J9601", "J9602", "J9691"]:
            df = make_dgns_prcdr_df(spark, [([code], [])])
            result = add_acuteRespiratoryFailure(df).collect()[0]
            assert result["acuteRespiratoryFailure"] == 1, code

    def test_dgns_and_prcdr_both_match_returns_1(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [(["J80"], ["5A1955Z"])])
        result = add_acuteRespiratoryFailure(df).collect()[0]
        assert result["acuteRespiratoryFailure"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteRespiratoryFailure
        df = make_dgns_prcdr_df(spark, [
            (["J80"], []),                       # dgns match
            ([], ["5A1935Z"]),                   # prcdr match
            (["I10", "E119"], ["00H00MZ"]),      # neither
            ([], []),                            # empty
            (["R0689"], ["5A1945Z"]),            # both match
        ])
        results = [r["acuteRespiratoryFailure"] for r in add_acuteRespiratoryFailure(df).collect()]
        assert results == [1, 1, 0, 0, 1]


# ============================================================
# End-to-end tests for add_acuteNeurologicalFailure
# ============================================================

ANF_DGNS_CODES = ["F05", "F06", "F53", "F531", "G931", "G934", "R401", "R4020", "R402A", "I6783"]
ANF_PRCDR_CODES = ["4A0034Z", "4A00X4Z", "4A0134Z", "4A01X4Z", "4A1034Z", "4A10X4Z"]


class TestAddAcuteNeurologicalFailure:

    @pytest.mark.parametrize("code", ANF_DGNS_CODES)
    def test_each_dgns_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [([code], [])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 1

    @pytest.mark.parametrize("code", ANF_PRCDR_CODES)
    def test_each_prcdr_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 1

    def test_dgns_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "G931"], ["00H00MZ"])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 1

    def test_prcdr_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "4A0134Z"])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 1

    def test_no_matching_codes_returns_0(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "J189"], ["00H00MZ"])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 0

    def test_empty_arrays_return_0(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes near the ANF lists but not in them.
        # F04/F07/F54/G930/G935/R400/R403/I6782 are not in the dgns list, nor F530 (postpartum depression), the
        # category R402 or the coma scale code R402142 (eyes open, spontaneous).
        # 4A0044Z is not in the prcdr list.
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [
            (["F04", "F07", "F54", "G930", "G935", "R400", "R403", "I6782", "F530", "R402", "R402142"], ["4A0044Z"])
        ])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 0

    def test_f06_g934_family_codes_return_1(self, spark):
        # Prefix matching: F06.x and G93.4x children match, not just the bare
        # F06 / G934. These are not in the exact list, so only startswith catches them.
        from cms.base import add_acuteNeurologicalFailure
        for code in ["F060", "F068", "G9340", "G9349"]:
            df = make_dgns_prcdr_df(spark, [([code], [])])
            result = add_acuteNeurologicalFailure(df).collect()[0]
            assert result["acuteNeurologicalFailure"] == 1, code

    def test_dgns_and_prcdr_both_match_returns_1(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [(["F05"], ["4A1034Z"])])
        result = add_acuteNeurologicalFailure(df).collect()[0]
        assert result["acuteNeurologicalFailure"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteNeurologicalFailure
        df = make_dgns_prcdr_df(spark, [
            (["F05"], []),                       # dgns match
            ([], ["4A0034Z"]),                   # prcdr match
            (["I10", "E119"], ["00H00MZ"]),      # neither
            ([], []),                            # empty
            (["I6783"], ["4A10X4Z"]),            # both match
        ])
        results = [r["acuteNeurologicalFailure"] for r in add_acuteNeurologicalFailure(df).collect()]
        assert results == [1, 1, 0, 0, 1]


# ============================================================
# End-to-end tests for add_coagulopathy
# ============================================================

COAG_DGNS_CODES = ["D65", "D688", "D689", "D696", "D473", "D681", "D6959", "D6951"]


class TestAddCoagulopathy:

    @pytest.mark.parametrize("code", COAG_DGNS_CODES)
    def test_each_code_alone_returns_1(self, spark, code):
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [[code]])
        result = add_coagulopathy(df).collect()[0]
        assert result["coagulopathy"] == 1

    def test_code_among_others_returns_1(self, spark):
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [["I10", "E119", "D696", "J189"]])
        result = add_coagulopathy(df).collect()[0]
        assert result["coagulopathy"] == 1

    def test_no_matching_code_returns_0(self, spark):
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [["I10", "E119", "J189"]])
        result = add_coagulopathy(df).collect()[0]
        assert result["coagulopathy"] == 0

    def test_empty_array_returns_0(self, spark):
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [[]])
        result = add_coagulopathy(df).collect()[0]
        assert result["coagulopathy"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes near the coag list but not in it.
        # D66 is hemophilia A (different from D65 / DIC).
        # D687/D690 are not in the list; D6952/D6958 are not in the list.
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [["D66", "D687", "D690", "D6952", "D6958", "D472"]])
        result = add_coagulopathy(df).collect()[0]
        assert result["coagulopathy"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_coagulopathy
        df = make_dgns_code_all_df(spark, [
            ["D65"],
            ["I10", "E119"],
            ["J189", "D6959"],
            [],
            ["D688", "D689"],
        ])
        results = [r["coagulopathy"] for r in add_coagulopathy(df).collect()]
        assert results == [1, 0, 1, 0, 1]


# ============================================================
# End-to-end tests for add_acuteHepaticInjuryFailure
# ============================================================

AHIF_DGNS_CODES = ["K720", "K762", "K763", "K716", "K759", "K7291"]


class TestAddAcuteHepaticInjuryFailure:

    @pytest.mark.parametrize("code", AHIF_DGNS_CODES)
    def test_each_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [[code]])
        result = add_acuteHepaticInjuryFailure(df).collect()[0]
        assert result["acuteHepaticInjuryFailure"] == 1

    def test_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [["I10", "E119", "K762", "J189"]])
        result = add_acuteHepaticInjuryFailure(df).collect()[0]
        assert result["acuteHepaticInjuryFailure"] == 1

    def test_no_matching_code_returns_0(self, spark):
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [["I10", "E119", "J189"]])
        result = add_acuteHepaticInjuryFailure(df).collect()[0]
        assert result["acuteHepaticInjuryFailure"] == 0

    def test_empty_array_returns_0(self, spark):
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [[]])
        result = add_acuteHepaticInjuryFailure(df).collect()[0]
        assert result["acuteHepaticInjuryFailure"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes near the AHIF list but not in it.
        # K721/K761/K764/K717/K758/K7290 are not in the list.
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [["K721", "K761", "K764", "K717", "K758", "K7290"]])
        result = add_acuteHepaticInjuryFailure(df).collect()[0]
        assert result["acuteHepaticInjuryFailure"] == 0

    def test_k720_family_codes_return_1(self, spark):
        # Prefix matching: K72.0x children (acute/subacute hepatic failure without
        # coma K7200, with coma K7201) match, not just the bare K720. Only startswith
        # catches these -- they are not in the exact list.
        from cms.base import add_acuteHepaticInjuryFailure
        for code in ["K7200", "K7201"]:
            df = make_dgns_code_all_df(spark, [[code]])
            result = add_acuteHepaticInjuryFailure(df).collect()[0]
            assert result["acuteHepaticInjuryFailure"] == 1, code

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteHepaticInjuryFailure
        df = make_dgns_code_all_df(spark, [
            ["K720"],
            ["I10", "E119"],
            ["J189", "K7291"],
            [],
            ["K762", "K763"],
        ])
        results = [r["acuteHepaticInjuryFailure"] for r in add_acuteHepaticInjuryFailure(df).collect()]
        assert results == [1, 0, 1, 0, 1]


# ============================================================
# End-to-end tests for add_acuteRenalInjuryFailure
# ============================================================

ARIF_DGNS_CODES = ["N17", "N003"]
# Real ICD-10-PCS codes for hemodialysis/peritoneal dialysis all start with 5A1D.
ARIF_PRCDR_CODES = ["5A1D00Z", "5A1D60Z", "5A1D70Z", "5A1D80Z", "5A1D90Z"]


class TestAddAcuteRenalInjuryFailure:

    @pytest.mark.parametrize("code", ARIF_DGNS_CODES)
    def test_each_dgns_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [([code], [])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 1

    @pytest.mark.parametrize("code", ARIF_PRCDR_CODES)
    def test_each_prcdr_code_alone_returns_1(self, spark, code):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 1

    def test_dgns_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "N17"], ["00H00MZ"])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 1

    def test_prcdr_code_among_others_returns_1(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "5A1D70Z"])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 1

    def test_no_matching_codes_returns_0(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "J189"], ["00H00MZ"])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 0

    def test_empty_arrays_return_0(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # N18/N19/N002 are not in the dgns list. 5A2D00Z / 5B1D00Z don't start with 5A1D.
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [(["N18", "N19", "N002"], ["5A2D00Z", "5B1D00Z"])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 0

    def test_n17_family_codes_return_1(self, spark):
        # Prefix matching: N17.x children (acute kidney failure subtypes, e.g. ATN
        # N170) match, not just the bare N17. Only startswith catches these.
        from cms.base import add_acuteRenalInjuryFailure
        for code in ["N170", "N171", "N172", "N179"]:
            df = make_dgns_prcdr_df(spark, [([code], [])])
            result = add_acuteRenalInjuryFailure(df).collect()[0]
            assert result["acuteRenalInjuryFailure"] == 1, code

    def test_dgns_and_prcdr_both_match_returns_1(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [(["N17"], ["5A1D90Z"])])
        result = add_acuteRenalInjuryFailure(df).collect()[0]
        assert result["acuteRenalInjuryFailure"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acuteRenalInjuryFailure
        df = make_dgns_prcdr_df(spark, [
            (["N17"], []),                       # dgns match
            ([], ["5A1D60Z"]),                   # prcdr match
            (["I10", "E119"], ["00H00MZ"]),      # neither
            ([], []),                            # empty
            (["N003"], ["5A1D80Z"]),             # both match
        ])
        results = [r["acuteRenalInjuryFailure"] for r in add_acuteRenalInjuryFailure(df).collect()]
        assert results == [1, 1, 0, 0, 1]


# ============================================================
# End-to-end tests for add_acidosis (add_acidosisDgns + add_acidosis)
# ============================================================

class TestAddAcidosis:

    def test_e872_alone_returns_1(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["E872"]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 1
        assert result["acidosisDgns"] == 1

    def test_e872_among_others_returns_1(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["I10", "E119", "E872", "J189"]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 1

    def test_no_e872_returns_0(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["I10", "E119", "J189"]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 0

    def test_empty_array_returns_0(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [[]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # E87 / E871 / E873 do NOT start with E872, so none match.
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["E87", "E871", "E873"]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 0

    def test_e872_prefixed_code_returns_1(self, spark):
        # Prefix matching: any code starting with E872 matches (per get_acidosisCondition).
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["E8720"]])
        result = add_acidosis(df).collect()[0]
        assert result["acidosis"] == 1

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [
            ["E872"],                          # acidosis
            ["I10", "E119"],                   # no acidosis
            ["J189", "E872"],                  # acidosis
            [],                                # no acidosis
            ["E871", "E873"],                  # similar but no exact match
            ["E872", "E872"],                  # duplicate E872 still 1
        ])
        results = [r["acidosis"] for r in add_acidosis(df).collect()]
        assert results == [1, 0, 1, 0, 0, 1]

    def test_acidosisDgns_column_also_added(self, spark):
        from cms.base import add_acidosis
        df = make_dgns_code_all_df(spark, [["E872"], ["I10"]])
        result_df = add_acidosis(df)
        assert "acidosisDgns" in result_df.columns
        assert "acidosis" in result_df.columns
        rows = result_df.collect()
        assert rows[0]["acidosisDgns"] == 1 and rows[0]["acidosis"] == 1
        assert rows[1]["acidosisDgns"] == 0 and rows[1]["acidosis"] == 0


# ============================================================
# End-to-end tests for add_rrt (add_rrtPrcdr + add_rrt)
# ============================================================

RRT_PRCDR_CODES = ["5A1D00Z", "5A1D60Z", "5A1D70Z", "5A1D80Z", "5A1D90Z"]


class TestAddRrt:

    @pytest.mark.parametrize("code", RRT_PRCDR_CODES)
    def test_each_5a1d_code_alone_returns_1(self, spark, code):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 1
        assert result["rrtPrcdr"] == 1

    def test_5a1d_code_among_others_returns_1(self, spark):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "5A1D90Z", "0DJ08ZZ"])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 1

    def test_no_5a1d_code_returns_0(self, spark):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "N17"], ["00H00MZ", "0DJ08ZZ"])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 0

    def test_empty_prcdr_array_returns_0(self, spark):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # 5A1C/5A1E/5A2D differ in the 4th character; 15A1D90Z does not start with 5A1D.
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [([], ["5A1C00Z", "5A1E00Z", "5A2D00Z", "15A1D90Z"])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 0

    def test_dgns_5a1d_does_not_trigger(self, spark):
        # The 5A1D match must come from prcdrCodeAll, not dgnsCodeAll.
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [(["5A1D90Z"], ["00H00MZ"])])
        result = add_rrt(df).collect()[0]
        assert result["rrt"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [
            ([], ["5A1D90Z"]),                       # RRT
            (["N17"], ["00H00MZ"]),                  # no RRT
            ([], ["0DJ08ZZ", "5A1D70Z"]),            # RRT
            ([], []),                                # no RRT
            ([], ["5A1C00Z", "5A2D00Z"]),            # similar but no
            (["I10"], ["5A1D00Z", "5A1D80Z"]),       # RRT (multiple matches)
        ])
        results = [r["rrt"] for r in add_rrt(df).collect()]
        assert results == [1, 0, 1, 0, 0, 1]

    def test_rrtPrcdr_column_also_added(self, spark):
        from cms.base import add_rrt
        df = make_dgns_prcdr_df(spark, [([], ["5A1D90Z"]), ([], ["00H00MZ"])])
        result_df = add_rrt(df)
        assert "rrtPrcdr" in result_df.columns
        assert "rrt" in result_df.columns
        rows = result_df.collect()
        assert rows[0]["rrtPrcdr"] == 1 and rows[0]["rrt"] == 1
        assert rows[1]["rrtPrcdr"] == 0 and rows[1]["rrt"] == 0


# ============================================================
# End-to-end tests for add_ecmo (add_ecmoPrcdr + add_ecmo)
# ============================================================

ECMO_PRCDR_CODES = ["5A15223", "5A1522F", "5A1522G", "5A1522H"]


class TestAddEcmo:

    @pytest.mark.parametrize("code", ECMO_PRCDR_CODES)
    def test_each_ecmo_code_alone_returns_1(self, spark, code):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 1
        assert result["ecmoPrcdr"] == 1

    def test_ecmo_code_among_others_returns_1(self, spark):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "5A1522G", "0DJ08ZZ"])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 1

    def test_no_ecmo_code_returns_0(self, spark):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "N17"], ["00H00MZ", "0DJ08ZZ"])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 0

    def test_empty_prcdr_array_returns_0(self, spark):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # 5A1522A/5A1522Z differ in the last character; 5A15220 and 5A1521F differ earlier.
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], ["5A1522A", "5A1522Z", "5A15220", "5A1521F"])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 0

    def test_dgns_ecmo_does_not_trigger(self, spark):
        # An ECMO code in dgnsCodeAll must not trigger ecmo.
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [(["5A1522F"], ["00H00MZ"])])
        result = add_ecmo(df).collect()[0]
        assert result["ecmo"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [
            ([], ["5A1522F"]),                          # ECMO (VA)
            (["N17"], ["00H00MZ"]),                     # no ECMO
            ([], ["0DJ08ZZ", "5A1522G"]),               # ECMO
            ([], []),                                   # no ECMO
            ([], ["5A1521F", "5A1522A"]),               # similar but no
            (["I10"], ["5A1522F", "5A1522H"]),          # ECMO (multiple matches)
        ])
        results = [r["ecmo"] for r in add_ecmo(df).collect()]
        assert results == [1, 0, 1, 0, 0, 1]

    def test_ecmoPrcdr_column_also_added(self, spark):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], ["5A1522F"]), ([], ["00H00MZ"])])
        result_df = add_ecmo(df)
        assert "ecmoPrcdr" in result_df.columns
        assert "ecmo" in result_df.columns
        rows = result_df.collect()
        assert rows[0]["ecmoPrcdr"] == 1 and rows[0]["ecmo"] == 1
        assert rows[1]["ecmoPrcdr"] == 0 and rows[1]["ecmo"] == 0

    @pytest.mark.parametrize("code", ["5A15A2F", "5A15A2G", "5A15A2H"])
    def test_intraoperative_code_counts_only_when_asked(self, spark, code):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], [code])])
        assert add_ecmo(df).first()["ecmo"] == 0
        assert add_ecmo(df, intraoperative=True).first()["ecmo"] == 1

    @pytest.mark.parametrize("code", ECMO_PRCDR_CODES)
    def test_other_codes_still_count_with_intraoperative(self, spark, code):
        from cms.base import add_ecmo
        df = make_dgns_prcdr_df(spark, [([], [code])])
        assert add_ecmo(df, intraoperative=True).first()["ecmo"] == 1


# ============================================================
# End-to-end tests for add_endoscopy (add_endoscopyPrcdr + add_endoscopy)
# ============================================================

# Representative codes spanning the endoscopy list (drainage, excision,
# extraction, inspection, insertion, occlusion, release, removal,
# reposition, restriction, revision, introduction, irrigation).
ENDOSCOPY_SAMPLE_CODES = [
    "0D917ZX",  # 0D9 drainage
    "0D9A7ZX",
    "0DB18ZX",  # 0DB excision
    "0DBE7ZX",
    "0DD18ZX",  # 0DD extraction
    "0DJ08ZZ",  # 0DJ inspection
    "0D20X0Z",  # 0D2 change
    "0D514ZZ",  # 0D5 destruction
    "0D767DZ",  # 0D7 dilation
    "0D9130Z",  # 0D9 (drainage with device)
    "0DH50DZ",  # 0DH insertion
    "0DL10CZ",  # 0DL occlusion
    "0DN97ZZ",  # 0DN release
    "0DP070Z",  # 0DP removal
    "0DS5XZZ",  # 0DS reposition
    "0DV67DZ",  # 0DV restriction
    "0DW03YZ",  # 0DW revision
    "0DWD3YZ",
    "3E0G328",  # 3E0G introduction
    "3E1G38Z",  # 3E1G irrigation
]


class TestAddEndoscopy:

    @pytest.mark.parametrize("code", ENDOSCOPY_SAMPLE_CODES)
    def test_each_endoscopy_code_alone_returns_1(self, spark, code):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [([], [code])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 1
        assert result["endoscopyPrcdr"] == 1

    def test_endoscopy_code_among_others_returns_1(self, spark):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [(["I10", "E119"], ["00H00MZ", "0DJ08ZZ", "5A1D90Z"])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 1

    def test_no_endoscopy_code_returns_0(self, spark):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [(["I10", "E119", "N17"], ["00H00MZ", "5A1D90Z", "5A1522F"])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 0

    def test_empty_prcdr_array_returns_0(self, spark):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [([], [])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 0

    def test_similar_but_different_codes_return_0(self, spark):
        # Codes that are NOT in the endoscopy list but look similar.
        # 0D917ZZ vs 0D917ZX (last char), 0DJ07ZZ vs 0DJ08ZZ (7th char),
        # 3E0G327 vs 3E0G328 (last char), 0DH50DY vs 0DH50DZ (last char).
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [([], ["0D917ZZ", "0DJ07ZZ", "3E0G327", "0DH50DY"])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 0

    def test_dgns_endoscopy_does_not_trigger(self, spark):
        # An endoscopy code placed in dgnsCodeAll must not trigger endoscopy.
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [(["0DJ08ZZ"], ["00H00MZ"])])
        result = add_endoscopy(df).collect()[0]
        assert result["endoscopy"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [
            ([], ["0DJ08ZZ"]),                          # endoscopy (inspection)
            (["N17"], ["00H00MZ"]),                     # no endoscopy
            ([], ["0D917ZX", "5A1D90Z"]),               # endoscopy (drainage)
            ([], []),                                   # no endoscopy
            ([], ["0D917ZZ", "3E0G327"]),               # similar but no
            (["I10"], ["3E1G38Z", "0DB18ZX"]),          # endoscopy (multiple matches)
        ])
        results = [r["endoscopy"] for r in add_endoscopy(df).collect()]
        assert results == [1, 0, 1, 0, 0, 1]

    def test_endoscopyPrcdr_column_also_added(self, spark):
        from cms.base import add_endoscopy
        df = make_dgns_prcdr_df(spark, [([], ["0DJ08ZZ"]), ([], ["00H00MZ"])])
        result_df = add_endoscopy(df)
        assert "endoscopyPrcdr" in result_df.columns
        assert "endoscopy" in result_df.columns
        rows = result_df.collect()
        assert rows[0]["endoscopyPrcdr"] == 1 and rows[0]["endoscopy"] == 1
        assert rows[1]["endoscopyPrcdr"] == 0 and rows[1]["endoscopy"] == 0


# ============================================================
# Tests for add_transferToIn
# ============================================================

class TestAddTransferToIn:

    def test_stus_cd_2_returns_1(self, spark):
        # 02 = discharged/transferred to a short-term general hospital
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [2])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 1

    def test_stus_cd_5_returns_1(self, spark):
        # 05 = discharged/transferred to other IPT care
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [5])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 1

    def test_stus_cd_1_returns_0(self, spark):
        # 01 = discharged to home/self care
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [1])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 0

    def test_stus_cd_20_returns_0(self, spark):
        # 20 = expired
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [20])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 0

    @pytest.mark.parametrize("code", [3, 4, 6, 7, 25, 30, 50, 65])
    def test_other_stus_codes_return_0(self, spark, code):
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [code])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 0

    def test_stus_cd_null_returns_0(self, spark):
        # F.col("STUS_CD").isin([2,5]) yields NULL on NULL input,
        # which falls into the .otherwise(0) branch.
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [None])
        result = add_transferToIn(df).collect()[0]
        assert result["transferToIn"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [2, 5, 1, 3, 20, 5, None, 2, 50])
        results = [r["transferToIn"] for r in add_transferToIn(df).collect()]
        assert results == [1, 1, 0, 0, 0, 1, 0, 1, 0]

    def test_column_added(self, spark):
        from cms.base import add_transferToIn
        df = make_stus_cd_df(spark, [2])
        result_df = add_transferToIn(df)
        assert "transferToIn" in result_df.columns
        assert "STUS_CD" in result_df.columns


# ============================================================
# Helper to build DataFrames with SRC_ADMS column
# ============================================================

def _src_adms_schema():
    return StructType([StructField("SRC_ADMS", IntegerType(), True)])


def make_src_adms_df(spark, codes):
    rows = [{"SRC_ADMS": c} for c in codes]
    return spark.createDataFrame(rows, schema=_src_adms_schema())


# ============================================================
# Tests for add_transferFromDifferentFacility
# ============================================================

class TestAddTransferFromDifferentFacility:

    def test_src_adms_4_returns_1(self, spark):
        # 04 = transfer from a different hospital
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [4])
        result = add_transferFromDifferentFacility(df).collect()[0]
        assert result["transferFromDifferentFacility"] == 1

    def test_src_adms_1_returns_0(self, spark):
        # 01 = physician referral
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [1])
        result = add_transferFromDifferentFacility(df).collect()[0]
        assert result["transferFromDifferentFacility"] == 0

    @pytest.mark.parametrize("code", [1, 2, 3, 5, 6, 7, 8, 9])
    def test_other_src_codes_return_0(self, spark, code):
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [code])
        result = add_transferFromDifferentFacility(df).collect()[0]
        assert result["transferFromDifferentFacility"] == 0

    def test_src_adms_null_returns_0(self, spark):
        # F.col("SRC_ADMS")==4 yields NULL on NULL input,
        # which falls into the .otherwise(0) branch.
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [None])
        result = add_transferFromDifferentFacility(df).collect()[0]
        assert result["transferFromDifferentFacility"] == 0

    def test_multiple_rows_mixed(self, spark):
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [4, 1, 2, 4, 5, None, 4, 9])
        results = [r["transferFromDifferentFacility"] for r in add_transferFromDifferentFacility(df).collect()]
        assert results == [1, 0, 0, 1, 0, 0, 1, 0]

    def test_column_added(self, spark):
        from cms.base import add_transferFromDifferentFacility
        df = make_src_adms_df(spark, [4])
        result_df = add_transferFromDifferentFacility(df)
        assert "transferFromDifferentFacility" in result_df.columns
        assert "SRC_ADMS" in result_df.columns


# ============================================================
# Helper to build a DataFrame using a real cms.schemas claim schema,
# padding unspecified fields with NULL.
# ============================================================

def make_real_claim_df(spark, claim_type, rows):
    """Build a DataFrame for the given claim_type using the production schema
    from cms.schemas. Each row only needs to specify the fields the test cares
    about; everything else in the schema is set to None.

    Args:
        claim_type: one of "opBase", "ipBase", "snfBase", "hhaBase", "hospBase"
        rows: list of dicts of partial field values.
    """
    from cms.schemas import schemas
    schema = schemas[claim_type]
    field_names = [f.name for f in schema.fields]
    padded = [{name: r.get(name) for name in field_names} for r in rows]
    return spark.createDataFrame(padded, schema=schema)


# ============================================================
# End-to-end tests for add_diedInVisit against real claim schemas
# ============================================================

class TestAddDiedInVisitEndToEnd:

    def test_ip_base_real_schema(self, spark):
        from cms.base import add_diedInVisit
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "STUS_CD": 20},   # expired -> 1
            {"DSYSRTKY": 2, "CLAIMNO": 102, "STUS_CD": 1},    # home -> 0
            {"DSYSRTKY": 3, "CLAIMNO": 103, "STUS_CD": 20},   # expired -> 1
            {"DSYSRTKY": 4, "CLAIMNO": 104, "STUS_CD": 3},    # SNF -> 0
            {"DSYSRTKY": 5, "CLAIMNO": 105, "STUS_CD": None}, # NULL -> NULL
            {"DSYSRTKY": 6, "CLAIMNO": 106, "STUS_CD": 2},    # transfer -> 0
        ]
        df = make_real_claim_df(spark, "ipBase", rows)
        result_df = add_diedInVisit(df)

        by_claim = {r["CLAIMNO"]: r["diedInVisit"] for r in result_df.collect()}
        assert by_claim[101] == 1
        assert by_claim[102] == 0
        assert by_claim[103] == 1
        assert by_claim[104] == 0
        assert by_claim[105] is None
        assert by_claim[106] == 0

    def test_ip_base_preserves_original_columns(self, spark):
        from cms.base import add_diedInVisit
        from cms.schemas import schemas
        rows = [{"DSYSRTKY": 1, "CLAIMNO": 101, "STUS_CD": 20}]
        df = make_real_claim_df(spark, "ipBase", rows)
        result_df = add_diedInVisit(df)
        # All original ipBase fields are still present.
        original_fields = [f.name for f in schemas["ipBase"].fields]
        for f in original_fields:
            assert f in result_df.columns, f"original column {f} dropped"
        assert "diedInVisit" in result_df.columns

    @pytest.mark.parametrize("claim_type", ["opBase", "ipBase", "snfBase", "hhaBase", "hospBase"])
    def test_all_base_claim_types_with_stus_cd(self, spark, claim_type):
        # add_diedInVisit is generic and should work on any base claim schema
        # that has STUS_CD.
        from cms.base import add_diedInVisit
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 1, "STUS_CD": 20},
            {"DSYSRTKY": 2, "CLAIMNO": 2, "STUS_CD": 1},
            {"DSYSRTKY": 3, "CLAIMNO": 3, "STUS_CD": None},
        ]
        df = make_real_claim_df(spark, claim_type, rows)
        result_df = add_diedInVisit(df)
        rows_out = sorted(result_df.collect(), key=lambda r: r["CLAIMNO"])
        assert rows_out[0]["diedInVisit"] == 1
        assert rows_out[1]["diedInVisit"] == 0
        assert rows_out[2]["diedInVisit"] is None

    def test_mortality_rate_from_real_ip_claims(self, spark):
        # End-to-end sanity check: in a 10-claim cohort with 3 deaths
        # (STUS_CD=20), the sum of diedInVisit should be 3.
        from cms.base import add_diedInVisit
        rows = [
            {"DSYSRTKY": i, "CLAIMNO": i, "STUS_CD": stus}
            for i, stus in enumerate([1, 20, 3, 20, 1, 4, 6, 20, 1, 50], start=1)
        ]
        df = make_real_claim_df(spark, "ipBase", rows)
        result_df = add_diedInVisit(df)
        total_deaths = result_df.agg(F.sum("diedInVisit")).collect()[0][0]
        assert total_deaths == 3
        total_claims = result_df.count()
        assert total_claims == 10


# ============================================================
# Helper: compute the absolute day-number that
# add_admission_date_info / add_death_date_info would produce for a
# YYYYMMDD integer. Used to construct DEATH_DT_DAY values consistent
# with the corresponding ADMSN_DT in end-to-end tests.
# ============================================================

def _real_day_number(date_int):
    import datetime
    from utilities import daysInYearsPriorDict
    s = str(date_int)
    year, month, day = int(s[:4]), int(s[4:6]), int(s[6:8])
    day_of_year = datetime.date(year, month, day).timetuple().tm_yday
    return daysInYearsPriorDict[year] + day_of_year


# ============================================================
# End-to-end tests for add_30DaysAfterAdmissionDateDead
# ============================================================

class TestAdd30DaysAfterAdmissionDateDead:

    def test_pipeline_with_real_ip_schema(self, spark):
        # Full pipeline: real ipBase schema -> add_admission_date_info ->
        # simulated MBSF join supplying DEATH_DT_DAY ->
        # add_daysDeadAfterAdmissionDate -> add_30DaysAfterAdmissionDateDead.
        from cms.base import (
            add_admission_date_info,
            add_daysDeadAfterAdmissionDate,
            add_30DaysAfterAdmissionDateDead,
        )
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": 20200115},  # death same day -> 1
            {"DSYSRTKY": 2, "CLAIMNO": 102, "ADMSN_DT": 20200115},  # death + 1 day  -> 1
            {"DSYSRTKY": 3, "CLAIMNO": 103, "ADMSN_DT": 20200115},  # death + 30 days (boundary) -> 1
            {"DSYSRTKY": 4, "CLAIMNO": 104, "ADMSN_DT": 20200115},  # death + 31 days -> 0
            {"DSYSRTKY": 5, "CLAIMNO": 105, "ADMSN_DT": 20200115},  # death + 90 days -> 0
            {"DSYSRTKY": 6, "CLAIMNO": 106, "ADMSN_DT": 20200115},  # alive (DEATH_DT_DAY null) -> 0
        ]
        df = make_real_claim_df(spark, "ipBase", rows)
        df = add_admission_date_info(df, "ip")

        deaths = [
            {"DSYSRTKY": 1, "DEATH_DT_DAY": _real_day_number(20200115)},
            {"DSYSRTKY": 2, "DEATH_DT_DAY": _real_day_number(20200116)},
            {"DSYSRTKY": 3, "DEATH_DT_DAY": _real_day_number(20200214)},
            {"DSYSRTKY": 4, "DEATH_DT_DAY": _real_day_number(20200215)},
            {"DSYSRTKY": 5, "DEATH_DT_DAY": _real_day_number(20200414)},
            {"DSYSRTKY": 6, "DEATH_DT_DAY": None},
        ]
        deaths_schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("DEATH_DT_DAY", IntegerType(), True),
        ])
        deaths_df = spark.createDataFrame(deaths, schema=deaths_schema)
        df = df.join(deaths_df, on="DSYSRTKY", how="left")

        df = add_daysDeadAfterAdmissionDate(df)
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))

        by_claim = {r["CLAIMNO"]: r["30DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert by_claim[101] == 1
        assert by_claim[102] == 1
        assert by_claim[103] == 1
        assert by_claim[104] == 0
        assert by_claim[105] == 0
        assert by_claim[106] == 0

    def test_boundary_day_30_is_inclusive(self, spark):
        # The check is <= 30, so exactly 30 days after admission is still flagged.
        from cms.base import add_daysDeadAfterAdmissionDate, add_30DaysAfterAdmissionDateDead
        rows = [
            {"DSYSRTKY": 1, "CLAIMNO": 1, "ADMSN_DT_DAY": 1000, "DEATH_DT_DAY": 1030},  # 30 days
            {"DSYSRTKY": 2, "CLAIMNO": 2, "ADMSN_DT_DAY": 1000, "DEATH_DT_DAY": 1031},  # 31 days
        ]
        schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("CLAIMNO", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("DEATH_DT_DAY", IntegerType(), True),
        ])
        df = spark.createDataFrame(rows, schema=schema)
        df = add_daysDeadAfterAdmissionDate(df)
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["30DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out[1] == 1
        assert out[2] == 0

    def test_alive_patient_returns_0(self, spark):
        # DEATH_DT_DAY null -> daysDeadAfterAdmissionDate null -> .otherwise(0).
        from cms.base import add_daysDeadAfterAdmissionDate, add_30DaysAfterAdmissionDateDead
        schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("CLAIMNO", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("DEATH_DT_DAY", IntegerType(), True),
        ])
        df = spark.createDataFrame(
            [{"DSYSRTKY": 1, "CLAIMNO": 1, "ADMSN_DT_DAY": 1000, "DEATH_DT_DAY": None}],
            schema=schema,
        )
        df = add_daysDeadAfterAdmissionDate(df)
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        row = df.collect()[0]
        assert row["daysDeadAfterAdmissionDate"] is None
        assert row["30DaysAfterAdmissionDateDead"] == 0

    def test_death_on_admission_day_returns_1(self, spark):
        # 0 days after admission still counts as 30-day mortality.
        from cms.base import add_daysDeadAfterAdmissionDate, add_30DaysAfterAdmissionDateDead
        schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("CLAIMNO", IntegerType(), True),
            StructField("ADMSN_DT_DAY", IntegerType(), True),
            StructField("DEATH_DT_DAY", IntegerType(), True),
        ])
        df = spark.createDataFrame(
            [{"DSYSRTKY": 1, "CLAIMNO": 1, "ADMSN_DT_DAY": 1000, "DEATH_DT_DAY": 1000}],
            schema=schema,
        )
        df = add_daysDeadAfterAdmissionDate(df)
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        row = df.collect()[0]
        assert row["daysDeadAfterAdmissionDate"] == 0
        assert row["30DaysAfterAdmissionDateDead"] == 1

    def test_30day_mortality_rate_real_ip_cohort(self, spark):
        # End-to-end aggregate check: 10-claim ipBase cohort, 4 deaths within 30
        # days of admission (claims 1, 3, 6, 9 die at +0, +5, +30, +12 respectively;
        # claims 2 and 7 die at +45 and +200; the rest are alive).
        from cms.base import (
            add_admission_date_info,
            add_daysDeadAfterAdmissionDate,
            add_30DaysAfterAdmissionDateDead,
        )
        admsn = 20200101
        rows = [{"DSYSRTKY": i, "CLAIMNO": i, "ADMSN_DT": admsn} for i in range(1, 11)]
        df = make_real_claim_df(spark, "ipBase", rows)
        df = add_admission_date_info(df, "ip")

        base_day = _real_day_number(admsn)
        death_offsets = {1: 0, 2: 45, 3: 5, 6: 30, 7: 200, 9: 12}  # others alive
        deaths = []
        for i in range(1, 11):
            deaths.append({
                "DSYSRTKY": i,
                "DEATH_DT_DAY": (base_day + death_offsets[i]) if i in death_offsets else None,
            })
        deaths_schema = StructType([
            StructField("DSYSRTKY", IntegerType(), True),
            StructField("DEATH_DT_DAY", IntegerType(), True),
        ])
        df = df.join(spark.createDataFrame(deaths, schema=deaths_schema), on="DSYSRTKY", how="left")

        df = add_daysDeadAfterAdmissionDate(df)
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))

        total_30day_deaths = df.agg(F.sum("30DaysAfterAdmissionDateDead")).collect()[0][0]
        assert total_30day_deaths == 4  # claims 1, 3, 6, 9
        assert df.count() == 10

    def test_truncated_window_with_no_death_is_null(self, spark):
        # Admitted 2020-12-15, so the 30-day window closes in 2021, past the end of a pull through 2020.
        from cms.base import add_30DaysAfterAdmissionDateDead
        df = add_30DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}, admsn=20201215),
                                              lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["30DaysAfterAdmissionDateDead"] is None

    def test_fully_observed_window_with_no_death_is_0(self, spark):
        from cms.base import add_30DaysAfterAdmissionDateDead
        df = add_30DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}),
                                              lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["30DaysAfterAdmissionDateDead"] == 0


# ============================================================
# Shared pipeline helpers for the remaining death-related functions.
# Each helper builds a real-schema ipBase DF, runs the date-info function
# to produce the *_DT_DAY column, simulates the MBSF death join, and
# returns the DF after the corresponding add_daysDead* call.
# ============================================================

_DEATHS_SCHEMA = StructType([
    StructField("DSYSRTKY", IntegerType(), True),
    StructField("DEATH_DT_DAY", IntegerType(), True),
])


def _setup_admission_pipeline(spark, claim_death_offsets, admsn=20200115):
    """Build a real ipBase DF (one row per claim), run add_admission_date_info,
    simulate the MBSF death join, and run add_daysDeadAfterAdmissionDate.

    claim_death_offsets: dict {CLAIMNO: offset-in-days-from-admission or None for alive}.
    """
    from cms.base import add_admission_date_info, add_daysDeadAfterAdmissionDate
    base_day = _real_day_number(admsn)
    rows = [{"DSYSRTKY": cn, "CLAIMNO": cn, "ADMSN_DT": admsn}
            for cn in claim_death_offsets]
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_admission_date_info(df, "ip")
    deaths = [{"DSYSRTKY": cn,
               "DEATH_DT_DAY": (base_day + off) if off is not None else None}
              for cn, off in claim_death_offsets.items()]
    deaths_df = spark.createDataFrame(deaths, schema=_DEATHS_SCHEMA)
    df = df.join(deaths_df, on="DSYSRTKY", how="left")
    df = add_daysDeadAfterAdmissionDate(df)
    return df


def _setup_through_pipeline(spark, claim_death_offsets, thru=20200115):
    """Same shape as _setup_admission_pipeline but for THRU_DT-based mortality.
    Uses cms.utilities.add_through_date_info to build THRU_DT_DAY."""
    from cms.utilities import add_through_date_info
    from cms.base import add_daysDeadAfterThroughDate
    base_day = _real_day_number(thru)
    rows = [{"DSYSRTKY": cn, "CLAIMNO": cn, "THRU_DT": thru}
            for cn in claim_death_offsets]
    df = make_real_claim_df(spark, "ipBase", rows)
    df = add_through_date_info(df)
    deaths = [{"DSYSRTKY": cn,
               "DEATH_DT_DAY": (base_day + off) if off is not None else None}
              for cn, off in claim_death_offsets.items()]
    deaths_df = spark.createDataFrame(deaths, schema=_DEATHS_SCHEMA)
    df = df.join(deaths_df, on="DSYSRTKY", how="left")
    df = add_daysDeadAfterThroughDate(df)
    return df


def _last_day_of(year):
    """Absolute day number of December 31 of `year`, ie the lastObservableDay of a pull ending there."""
    from cms.utilities import get_lastObservableDay
    return get_lastObservableDay(year)


# ============================================================
# Tests for add_daysDeadAfterAdmissionDate
# ============================================================

class TestAddDaysDeadAfterAdmissionDate:

    def test_computes_offset_end_to_end(self, spark):
        df = _setup_admission_pipeline(spark, {1: 0, 2: 5, 3: 30, 4: 100, 5: None})
        out = {r["CLAIMNO"]: r["daysDeadAfterAdmissionDate"] for r in df.collect()}
        assert out[1] == 0
        assert out[2] == 5
        assert out[3] == 30
        assert out[4] == 100
        assert out[5] is None

    def test_negative_when_death_precedes_admission(self, spark):
        # In production filter_visits_in_living_period would drop such rows;
        # the function itself simply subtracts.
        df = _setup_admission_pipeline(spark, {1: -3})
        out = df.collect()[0]
        assert out["daysDeadAfterAdmissionDate"] == -3


# ============================================================
# Tests for add_daysDeadAfterThroughDate
# ============================================================

class TestAddDaysDeadAfterThroughDate:

    def test_computes_offset_end_to_end(self, spark):
        df = _setup_through_pipeline(spark, {1: 0, 2: 5, 3: 90, 4: 200, 5: None})
        out = {r["CLAIMNO"]: r["daysDeadAfterThroughDate"] for r in df.collect()}
        assert out[1] == 0
        assert out[2] == 5
        assert out[3] == 90
        assert out[4] == 200
        assert out[5] is None

    def test_negative_when_death_precedes_through(self, spark):
        df = _setup_through_pipeline(spark, {1: -1})
        out = df.collect()[0]
        assert out["daysDeadAfterThroughDate"] == -1


# ============================================================
# Tests for add_90DaysAfterAdmissionDateDead
# ============================================================

class TestAdd90DaysAfterAdmissionDateDead:

    def test_pipeline_with_real_ip_schema(self, spark):
        from cms.base import add_90DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {
            1: 0,     # 1
            2: 30,    # 1
            3: 89,    # 1
            4: 90,    # 1 (boundary)
            5: 91,    # 0
            6: 200,   # 0
            7: None,  # 0
        })
        df = add_90DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["90DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 1, 3: 1, 4: 1, 5: 0, 6: 0, 7: 0}

    def test_boundary_day_90_is_inclusive(self, spark):
        from cms.base import add_90DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {1: 90, 2: 91})
        df = add_90DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["90DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 0}

    def test_alive_returns_0(self, spark):
        from cms.base import add_90DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {1: None})
        df = add_90DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        assert df.collect()[0]["90DaysAfterAdmissionDateDead"] == 0

    def test_fully_observed_window_with_no_death_is_0(self, spark):
        # Admitted 2020-01-15, the 90-day window closes in April 2020, well inside a pull through 2020.
        from cms.base import add_90DaysAfterAdmissionDateDead
        df = add_90DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None, 2: 50, 3: 100}),
                                              lastObservableDay=_last_day_of(2020))
        out = {r["CLAIMNO"]: r["90DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out == {1: 0, 2: 1, 3: 0}

    def test_truncated_window_with_no_death_is_null(self, spark):
        from cms.base import add_90DaysAfterAdmissionDateDead
        df = add_90DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}, admsn=20201215),
                                              lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["90DaysAfterAdmissionDateDead"] is None


# ============================================================
# Tests for add_365DaysAfterAdmissionDateDead
# ============================================================

class TestAdd365DaysAfterAdmissionDateDead:

    def test_pipeline_with_real_ip_schema(self, spark):
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {
            1: 0,     # 1
            2: 90,    # 1
            3: 200,   # 1
            4: 365,   # 1 (boundary)
            5: 366,   # 0
            6: 500,   # 0
            7: None,  # 0
        })
        df = add_365DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["365DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 1, 3: 1, 4: 1, 5: 0, 6: 0, 7: 0}

    def test_boundary_day_365_is_inclusive(self, spark):
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {1: 365, 2: 366})
        df = add_365DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["365DaysAfterAdmissionDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 0}

    def test_alive_returns_0(self, spark):
        # A missing death date means "survived" only once the window is fully observed, which a pull
        # running through 2027 makes true of a 2020 admission.
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = _setup_admission_pipeline(spark, {1: None})
        df = add_365DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] == 0

    def test_truncated_window_with_no_death_is_null(self, spark):
        # Admitted 2020-01-15, so the 365-day window closes in 2021, past the end of a pull through 2020.
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = add_365DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}),
                                               lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] is None

    def test_death_inside_truncated_window_still_flags_1(self, spark):
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = add_365DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: 30}),
                                               lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] == 1

    def test_known_death_after_window_is_0_even_when_censored(self, spark):
        # Outliving the window is observed here, not assumed, so censoring does not apply.
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = add_365DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: 400}),
                                               lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] == 0

    def test_window_ending_exactly_on_last_observable_day_is_observed(self, spark):
        # 2020 is a leap year, so 2020-01-01 + 365 days is 2020-12-31, the last observable day.
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = add_365DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}, admsn=20200101),
                                               lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] == 0

    def test_window_ending_one_day_past_is_censored(self, spark):
        from cms.base import add_365DaysAfterAdmissionDateDead
        df = add_365DaysAfterAdmissionDateDead(_setup_admission_pipeline(spark, {1: None}, admsn=20200102),
                                               lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["365DaysAfterAdmissionDateDead"] is None


# ============================================================
# Tests for add_90DaysAfterThroughDateDead
# ============================================================

class TestAdd90DaysAfterThroughDateDead:

    def test_pipeline_with_real_ip_schema(self, spark):
        from cms.base import add_90DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {
            1: 0,     # 1
            2: 30,    # 1
            3: 89,    # 1
            4: 90,    # 1 (boundary)
            5: 91,    # 0
            6: 200,   # 0
            7: None,  # 0
        })
        df = add_90DaysAfterThroughDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["90DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 1, 3: 1, 4: 1, 5: 0, 6: 0, 7: 0}

    def test_boundary_day_90_is_inclusive(self, spark):
        from cms.base import add_90DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {1: 90, 2: 91})
        df = add_90DaysAfterThroughDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["90DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 0}

    def test_alive_returns_0(self, spark):
        from cms.base import add_90DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {1: None})
        df = add_90DaysAfterThroughDateDead(df, _last_day_of(2027))
        assert df.collect()[0]["90DaysAfterThroughDateDead"] == 0

    def test_censoring_is_measured_from_the_through_day(self, spark):
        # Through date 2020-12-15, so the 90-day window closes in 2021 and only the death is observed.
        from cms.base import add_90DaysAfterThroughDateDead
        df = add_90DaysAfterThroughDateDead(_setup_through_pipeline(spark, {1: None, 2: 10}, thru=20201215),
                                            lastObservableDay=_last_day_of(2020))
        out = {r["CLAIMNO"]: r["90DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: None, 2: 1}

    def test_fully_observed_window_with_no_death_is_0(self, spark):
        from cms.base import add_90DaysAfterThroughDateDead
        df = add_90DaysAfterThroughDateDead(_setup_through_pipeline(spark, {1: None}),
                                            lastObservableDay=_last_day_of(2020))
        assert df.collect()[0]["90DaysAfterThroughDateDead"] == 0


# ============================================================
# Tests for add_365DaysAfterThroughDateDead
# ============================================================

class TestAdd365DaysAfterThroughDateDead:

    def test_pipeline_with_real_ip_schema(self, spark):
        from cms.base import add_365DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {
            1: 0,     # 1
            2: 90,    # 1
            3: 200,   # 1
            4: 365,   # 1 (boundary)
            5: 366,   # 0
            6: 500,   # 0
            7: None,  # 0
        })
        df = add_365DaysAfterThroughDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["365DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 1, 3: 1, 4: 1, 5: 0, 6: 0, 7: 0}

    def test_boundary_day_365_is_inclusive(self, spark):
        from cms.base import add_365DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {1: 365, 2: 366})
        df = add_365DaysAfterThroughDateDead(df, _last_day_of(2027))
        out = {r["CLAIMNO"]: r["365DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: 1, 2: 0}

    def test_alive_returns_0(self, spark):
        from cms.base import add_365DaysAfterThroughDateDead
        df = _setup_through_pipeline(spark, {1: None})
        df = add_365DaysAfterThroughDateDead(df, _last_day_of(2027))
        assert df.collect()[0]["365DaysAfterThroughDateDead"] == 0

    def test_truncated_window_with_no_death_is_null(self, spark):
        from cms.base import add_365DaysAfterThroughDateDead
        df = add_365DaysAfterThroughDateDead(_setup_through_pipeline(spark, {1: None, 2: 10}),
                                             lastObservableDay=_last_day_of(2020))
        out = {r["CLAIMNO"]: r["365DaysAfterThroughDateDead"] for r in df.collect()}
        assert out == {1: None, 2: 1}


# ============================================================
# Cross-function consistency: 30 -> 90 -> 365 (admission-based)
# and 90 -> 365 (through-based). If a claim is flagged at horizon X,
# it must also be flagged at every larger horizon.
# ============================================================

class TestMortalityFlagConsistency:

    def test_admission_flags_are_monotone(self, spark):
        from cms.base import (
            add_30DaysAfterAdmissionDateDead,
            add_90DaysAfterAdmissionDateDead,
            add_365DaysAfterAdmissionDateDead,
        )
        df = _setup_admission_pipeline(spark, {1: 15, 2: 60, 3: 200, 4: 500, 5: None})
        df = add_30DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        df = add_90DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        df = add_365DaysAfterAdmissionDateDead(df, _last_day_of(2027))
        for r in df.collect():
            assert r["30DaysAfterAdmissionDateDead"] <= r["90DaysAfterAdmissionDateDead"]
            assert r["90DaysAfterAdmissionDateDead"] <= r["365DaysAfterAdmissionDateDead"]

    def test_through_flags_are_monotone(self, spark):
        from cms.base import (
            add_90DaysAfterThroughDateDead,
            add_365DaysAfterThroughDateDead,
        )
        df = _setup_through_pipeline(spark, {1: 15, 2: 60, 3: 200, 4: 500, 5: None})
        df = add_90DaysAfterThroughDateDead(df, _last_day_of(2027))
        df = add_365DaysAfterThroughDateDead(df, _last_day_of(2027))
        for r in df.collect():
            assert r["90DaysAfterThroughDateDead"] <= r["365DaysAfterThroughDateDead"]


# ============================================================
# End-to-end tests for add_prior_hospitalization_info
#
# add_prior_hospitalization_info(baseDF, ipBaseDF) consumes derived columns:
#   baseDF   -> DSYSRTKY, CLAIMNO, ADMSN_DT_DAY, ADMSN_DT_MONTH, ffsFirstMonth
#   ipBaseDF -> DSYSRTKY, THRU_DT_DAY, shortTermInpatientOrganization
# These tests build both DataFrames from the real cms.schemas ipBase schema and run
# the actual date-enrichment pipeline that produces those columns
# (base.add_admission_date_info for the index stays, utilities.add_through_date_info
# for the prior-history stays), simulating only the MBSF-supplied ffsFirstMonth via a
# join -- the same end-to-end approach used by the add_30DaysAfterAdmissionDateDead
# tests above.
# ============================================================

def _real_month_number(date_int):
    """Absolute month number add_admission_date_info would produce for a YYYYMMDD int
    (monthsInYearsPrior[year] + month-of-year). Mirrors _real_day_number for months so
    ffsFirstMonth values can be set relative to a claim's real ADMSN_DT_MONTH."""
    from utilities import monthsInYearsPriorDict
    s = str(date_int)
    year, month = int(s[:4]), int(s[4:6])
    return monthsInYearsPriorDict[year] + month


def _ffs_first_month(admsn_dt, coverage_months):
    """ffsFirstMonth value giving exactly `coverage_months` of FFS coverage before admsn_dt,
    i.e. ADMSN_DT_MONTH - ffsFirstMonth == coverage_months."""
    return _real_month_number(admsn_dt) - coverage_months


_PRIOR_HOSP_FFS_SCHEMA = StructType([
    StructField("DSYSRTKY", IntegerType(), True),
    StructField("ffsFirstMonth", IntegerType(), True),
])


def _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs):
    """Build the (baseDF, ipBaseDF) pair add_prior_hospitalization_info expects, end-to-end.

    index_claims: list of dicts {DSYSRTKY, CLAIMNO, ADMSN_DT, ffsFirstMonth} -- the index
        (receiving) stays. Built from the real ipBase schema, run through
        add_admission_date_info (producing ADMSN_DT_DAY/ADMSN_DT_MONTH), then joined to a
        simulated MBSF frame supplying ffsFirstMonth. ffsFirstMonth is a per-beneficiary
        value (real MBSF gives one first-FFS-month per DSYSRTKY), so claims sharing a
        DSYSRTKY must agree on it; the simulated frame is deduped to one row per beneficiary.
    prior_throughs: list of dicts {DSYSRTKY, THRU_DT} -- one row per prior inpatient stay.
        Built from the real ipBase schema, run through add_through_date_info (producing
        THRU_DT_DAY), all at short term acute hospitals (shortTermInpatientOrganization=1).
    """
    from cms.base import add_admission_date_info
    from cms.utilities import add_through_date_info

    base_rows = [{"DSYSRTKY": c["DSYSRTKY"], "CLAIMNO": c["CLAIMNO"], "ADMSN_DT": c["ADMSN_DT"]}
                 for c in index_claims]
    baseDF = make_real_claim_df(spark, "ipBase", base_rows)
    baseDF = add_admission_date_info(baseDF, "ip")

    # One ffsFirstMonth per beneficiary; conflicting values for the same DSYSRTKY are a
    # test-authoring error (real MBSF supplies a single first-FFS-month per beneficiary).
    ffs_by_bene = {}
    for c in index_claims:
        prev = ffs_by_bene.setdefault(c["DSYSRTKY"], c["ffsFirstMonth"])
        assert prev == c["ffsFirstMonth"], \
            f"conflicting ffsFirstMonth for DSYSRTKY {c['DSYSRTKY']}"
    ffs_rows = [{"DSYSRTKY": k, "ffsFirstMonth": v} for k, v in ffs_by_bene.items()]
    ffsDF = spark.createDataFrame(ffs_rows, schema=_PRIOR_HOSP_FFS_SCHEMA)
    baseDF = baseDF.join(ffsDF, on="DSYSRTKY", how="left_outer")

    ip_rows = [{"DSYSRTKY": p["DSYSRTKY"], "THRU_DT": p["THRU_DT"]} for p in prior_throughs]
    ipBaseDF = make_real_claim_df(spark, "ipBase", ip_rows)
    ipBaseDF = add_through_date_info(ipBaseDF).withColumn("shortTermInpatientOrganization", F.lit(1))

    return baseDF, ipBaseDF


class TestAddPriorHospitalizationInfoEndToEnd:

    def test_counts_window_boundaries_real_pipeline(self, spark):
        # One beneficiary, index admission 2021-06-01, plenty of FFS coverage.
        # Prior ip THRU dates chosen at exact day-difference boundaries:
        #   2021-06-01 (diff 0)   -> excluded (must be >= 1 day before admission)
        #   2021-05-02 (diff 30)  -> 6mo + 12mo
        #   2021-02-21 (diff 100) -> 6mo + 12mo
        #   2020-12-01 (diff 182) -> 6mo + 12mo  (6-month upper boundary, inclusive)
        #   2020-11-30 (diff 183) -> 12mo only
        #   2020-06-01 (diff 365) -> 12mo only   (12-month upper boundary, inclusive)
        #   2020-05-31 (diff 366) -> excluded
        # Expected: hospitalizationsIn12Months == 5, hospitalizationsIn6Months == 3.
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
                         "ffsFirstMonth": _ffs_first_month(admsn, 24)}]
        prior_throughs = [
            {"DSYSRTKY": 1, "THRU_DT": 20210601},  # diff 0   -> excluded
            {"DSYSRTKY": 1, "THRU_DT": 20210502},  # diff 30  -> 6 + 12
            {"DSYSRTKY": 1, "THRU_DT": 20210221},  # diff 100 -> 6 + 12
            {"DSYSRTKY": 1, "THRU_DT": 20201201},  # diff 182 -> 6 + 12
            {"DSYSRTKY": 1, "THRU_DT": 20201130},  # diff 183 -> 12 only
            {"DSYSRTKY": 1, "THRU_DT": 20200601},  # diff 365 -> 12 only
            {"DSYSRTKY": 1, "THRU_DT": 20200531},  # diff 366 -> excluded
        ]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert r["hospitalizationsIn12Months"] == 5
        assert r["hospitalizationsIn6Months"] == 3
        assert r["hospitalizedIn12Months"] == 1
        assert r["hospitalizedIn6Months"] == 1

    def test_no_prior_hospitalizations_returns_zero(self, spark):
        # Beneficiary with full coverage but no qualifying prior ip stay: counts are 0
        # (left_outer miss -> fillna(0)), flags are 0 -- not null.
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
                         "ffsFirstMonth": _ffs_first_month(admsn, 24)}]
        # Only an ip stay AFTER the admission (diff < 1) -> never qualifies.
        prior_throughs = [{"DSYSRTKY": 1, "THRU_DT": 20210701}]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert r["hospitalizationsIn12Months"] == 0
        assert r["hospitalizationsIn6Months"] == 0
        assert r["hospitalizedIn12Months"] == 0
        assert r["hospitalizedIn6Months"] == 0

    def test_coverage_below_6_months_nulls_both_windows(self, spark):
        # ADMSN_DT_MONTH - ffsFirstMonth == 3 (< 6 and < 12): both lookbacks are null
        # even though a qualifying prior stay exists.
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
                         "ffsFirstMonth": _ffs_first_month(admsn, 3)}]
        prior_throughs = [{"DSYSRTKY": 1, "THRU_DT": 20210221}]  # diff 100, would be 1/1
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert r["hospitalizationsIn12Months"] is None
        assert r["hospitalizationsIn6Months"] is None
        assert r["hospitalizedIn12Months"] is None
        assert r["hospitalizedIn6Months"] is None

    def test_coverage_between_6_and_12_months_nulls_only_12_month(self, spark):
        # ADMSN_DT_MONTH - ffsFirstMonth == 8 (>= 6 but < 12): the 6-month window is kept
        # while the 12-month window is nulled. This exercises the per-window FFS logic
        # independently (the two windows now share one aggregation but keep separate nulling).
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
                         "ffsFirstMonth": _ffs_first_month(admsn, 8)}]
        prior_throughs = [{"DSYSRTKY": 1, "THRU_DT": 20210221}]  # diff 100 -> within 6mo
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert r["hospitalizationsIn12Months"] is None
        assert r["hospitalizedIn12Months"] is None
        assert r["hospitalizationsIn6Months"] == 1
        assert r["hospitalizedIn6Months"] == 1

    def test_ffs_coverage_exact_boundaries(self, spark):
        # Coverage exactly 12 months (not < 12) -> 12mo kept; coverage exactly 6 months
        # (not < 6, but < 12) -> 6mo kept, 12mo nulled. Both have one prior stay at diff 100.
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        index_claims = [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
             "ffsFirstMonth": _ffs_first_month(admsn, 12)},  # exactly 12 months
            {"DSYSRTKY": 2, "CLAIMNO": 102, "ADMSN_DT": admsn,
             "ffsFirstMonth": _ffs_first_month(admsn, 6)},   # exactly 6 months
        ]
        prior_throughs = [
            {"DSYSRTKY": 1, "THRU_DT": 20210221},  # diff 100
            {"DSYSRTKY": 2, "THRU_DT": 20210221},  # diff 100
        ]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        by_claim = {r["CLAIMNO"]: r for r in
                    add_prior_hospitalization_info(baseDF, ipBaseDF).collect()}
        # exactly-12-months beneficiary: both windows kept
        assert by_claim[101]["hospitalizationsIn12Months"] == 1
        assert by_claim[101]["hospitalizationsIn6Months"] == 1
        # exactly-6-months beneficiary: 12mo nulled, 6mo kept
        assert by_claim[102]["hospitalizationsIn12Months"] is None
        assert by_claim[102]["hospitalizationsIn6Months"] == 1

    def test_null_ffsFirstMonth_nulls_both_windows(self, spark):
        # No FFS month known: coverage cannot be confirmed, so both lookbacks are null
        # even though a qualifying prior stay exists.
        from cms.base import add_prior_hospitalization_info
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": 20210601, "ffsFirstMonth": None}]
        prior_throughs = [{"DSYSRTKY": 1, "THRU_DT": 20210221}]  # diff 100, would be 1/1
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert r["hospitalizationsIn12Months"] is None
        assert r["hospitalizationsIn6Months"] is None
        assert r["hospitalizedIn12Months"] is None
        assert r["hospitalizedIn6Months"] is None

    def test_multiple_beneficiaries_counted_independently(self, spark):
        # Three beneficiaries in one run; each beneficiary's prior stays must not leak into
        # another's count (partition by DSYSRTKY/ADMSN_DT_DAY/CLAIMNO).
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        ffs = _ffs_first_month(admsn, 24)
        index_claims = [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn, "ffsFirstMonth": ffs},
            {"DSYSRTKY": 2, "CLAIMNO": 102, "ADMSN_DT": admsn, "ffsFirstMonth": ffs},
            {"DSYSRTKY": 3, "CLAIMNO": 103, "ADMSN_DT": admsn, "ffsFirstMonth": ffs},
        ]
        prior_throughs = [
            {"DSYSRTKY": 1, "THRU_DT": 20210502},  # diff 30  -> 6 + 12
            {"DSYSRTKY": 1, "THRU_DT": 20201201},  # diff 182 -> 6 + 12
            {"DSYSRTKY": 1, "THRU_DT": 20201130},  # diff 183 -> 12 only
            {"DSYSRTKY": 2, "THRU_DT": 20200601},  # diff 365 -> 12 only
            # beneficiary 3 has no prior stays
        ]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        by_claim = {r["CLAIMNO"]: r for r in
                    add_prior_hospitalization_info(baseDF, ipBaseDF).collect()}
        assert by_claim[101]["hospitalizationsIn12Months"] == 3
        assert by_claim[101]["hospitalizationsIn6Months"] == 2
        assert by_claim[102]["hospitalizationsIn12Months"] == 1
        assert by_claim[102]["hospitalizationsIn6Months"] == 0
        assert by_claim[102]["hospitalizedIn6Months"] == 0
        assert by_claim[103]["hospitalizationsIn12Months"] == 0
        assert by_claim[103]["hospitalizationsIn6Months"] == 0

    def test_same_beneficiary_index_claims_partitioned_by_admission(self, spark):
        # One beneficiary with two index stays at different admission dates. Each index claim
        # must count only stays in its OWN look-back window, from the shared prior-stay pool.
        from cms.base import add_prior_hospitalization_info
        # ffsFirstMonth is per beneficiary: anchor it 24 months before the EARLIER admission
        # so both index stays have >= 12 months of coverage (the later stay gets even more).
        shared_ffs = _ffs_first_month(20200601, 24)
        index_claims = [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": 20210601, "ffsFirstMonth": shared_ffs},
            {"DSYSRTKY": 1, "CLAIMNO": 111, "ADMSN_DT": 20200601, "ffsFirstMonth": shared_ffs},
        ]
        prior_throughs = [
            # diff 30 before 2021-06-01; ~382 days before 2020-06-01 admission would be
            # negative (after it) -> only counts for claim 101.
            {"DSYSRTKY": 1, "THRU_DT": 20210502},
            # diff 17 before 2020-06-01; ~382 days before 2021-06-01 (outside 365)
            # -> only counts for claim 111.
            {"DSYSRTKY": 1, "THRU_DT": 20200515},
        ]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        by_claim = {r["CLAIMNO"]: r for r in
                    add_prior_hospitalization_info(baseDF, ipBaseDF).collect()}
        assert by_claim[101]["hospitalizationsIn12Months"] == 1
        assert by_claim[101]["hospitalizationsIn6Months"] == 1
        assert by_claim[111]["hospitalizationsIn12Months"] == 1
        assert by_claim[111]["hospitalizationsIn6Months"] == 1

    def test_output_columns_added_and_originals_preserved(self, spark):
        # The four documented output columns are added and every original ipBase field
        # (plus the pipeline-derived columns) survives the two joins.
        from cms.base import add_prior_hospitalization_info
        from cms.schemas import schemas
        admsn = 20210601
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn,
                         "ffsFirstMonth": _ffs_first_month(admsn, 24)}]
        prior_throughs = [{"DSYSRTKY": 1, "THRU_DT": 20210221}]
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(spark, index_claims, prior_throughs)
        result_df = add_prior_hospitalization_info(baseDF, ipBaseDF)
        for c in ("hospitalizationsIn12Months", "hospitalizedIn12Months",
                  "hospitalizationsIn6Months", "hospitalizedIn6Months"):
            assert c in result_df.columns
        for f in (f.name for f in schemas["ipBase"].fields):
            assert f in result_df.columns, f"original column {f} dropped"
        # No row duplication introduced by the join-back.
        assert result_df.count() == 1

    def test_op_anchors_on_through_date(self, spark):
        # claimType="op": op claims have no ADMSN_DT, so the window and the FFS gate key on
        # THRU_DT_DAY / THRU_DT_MONTH. Beneficiary 2 has 11 months of coverage -> 12mo NULL, 6mo kept.
        from cms.base import add_prior_hospitalization_info
        from cms.utilities import add_through_date_info
        thru = 20210601
        baseDF = add_through_date_info(make_real_claim_df(spark, "opBase", [
            {"DSYSRTKY": 1, "CLAIMNO": 101, "THRU_DT": thru},
            {"DSYSRTKY": 2, "CLAIMNO": 102, "THRU_DT": thru}]))
        ffsDF = spark.createDataFrame([{"DSYSRTKY": 1, "ffsFirstMonth": _ffs_first_month(thru, 24)},
                                       {"DSYSRTKY": 2, "ffsFirstMonth": _ffs_first_month(thru, 11)}],
                                      schema=_PRIOR_HOSP_FFS_SCHEMA)
        baseDF = baseDF.join(ffsDF, on="DSYSRTKY")
        ipBaseDF = add_through_date_info(make_real_claim_df(spark, "ipBase", [
            {"DSYSRTKY": 1, "THRU_DT": 20210221},   # 100 days before -> 6mo + 12mo
            {"DSYSRTKY": 1, "THRU_DT": 20201130},   # 183 days before -> 12mo only
            {"DSYSRTKY": 1, "THRU_DT": 20210601},   # same day -> excluded
            {"DSYSRTKY": 2, "THRU_DT": 20210221}])).withColumn("shortTermInpatientOrganization", F.lit(1))
        r = {row["DSYSRTKY"]: row for row in
             add_prior_hospitalization_info(baseDF, ipBaseDF, claimType="op").collect()}
        assert r[1]["hospitalizationsIn12Months"] == 2
        assert r[1]["hospitalizationsIn6Months"] == 1
        assert r[2]["hospitalizationsIn12Months"] is None
        assert r[2]["hospitalizationsIn6Months"] == 1

    def test_counts_only_short_term_acute_claims(self, spark):
        # 3 prior ip claims, the one 100 days before at a long term care (or rehab, psychiatric, children's) hospital
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(
            spark,
            [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn, "ffsFirstMonth": _ffs_first_month(admsn, 24)}],
            [{"DSYSRTKY": 1, "THRU_DT": t} for t in (20210502, 20210221, 20201130)])
        ipBaseDF = ipBaseDF.withColumn("shortTermInpatientOrganization", (F.col("THRU_DT") != 20210221).cast("int"))
        r = add_prior_hospitalization_info(baseDF, ipBaseDF).collect()[0]
        assert (r["hospitalizationsIn12Months"], r["hospitalizationsIn6Months"]) == (2, 1)

    def test_without_the_short_term_flag_raises(self, spark):
        from cms.base import add_prior_hospitalization_info
        admsn = 20210601
        baseDF, ipBaseDF = _setup_prior_hospitalization_dfs(
            spark, [{"DSYSRTKY": 1, "CLAIMNO": 101, "ADMSN_DT": admsn, "ffsFirstMonth": _ffs_first_month(admsn, 24)}],
            [{"DSYSRTKY": 1, "THRU_DT": 20210502}])
        with pytest.raises(ValueError, match="shortTermInpatientOrganization"):
            add_prior_hospitalization_info(baseDF, ipBaseDF.drop("shortTermInpatientOrganization"))

    def test_unsupported_claimType_raises(self, spark):
        from cms.base import add_prior_hospitalization_info
        with pytest.raises(ValueError):
            add_prior_hospitalization_info(None, None, claimType="snf")


# ============================================================
# End-to-end tests for add_hospiceIn12Months
#
# A hospice stay is [HSPCSTRT, THRU_DT]; it counts if it overlaps [anchor-364, anchor],
# where the anchor is ADMSN_DT for ip and THRU_DT for op. With anchor 2021-06-01,
# anchor-364 is 2020-06-02 and anchor-365 is 2020-06-01.
# ============================================================

def _setup_hospice_prior_dfs(spark, index_claims, hospice_stays, claimType="ip"):
    """index_claims: dicts {DSYSRTKY, CLAIMNO, DT, ffsFirstMonth}, DT being the anchor date
    (ADMSN_DT for ip, THRU_DT for op). hospice_stays: dicts {DSYSRTKY, HSPCSTRT, THRU_DT}."""
    from cms.base import add_admission_date_info
    from cms.utilities import add_through_date_info
    anchorCol = "ADMSN_DT" if claimType == "ip" else "THRU_DT"
    baseDF = make_real_claim_df(spark, f"{claimType}Base",
                                [{"DSYSRTKY": c["DSYSRTKY"], "CLAIMNO": c["CLAIMNO"], anchorCol: c["DT"]}
                                 for c in index_claims])
    baseDF = add_admission_date_info(baseDF, "ip") if claimType == "ip" else add_through_date_info(baseDF)
    ffs_rows = {c["DSYSRTKY"]: c["ffsFirstMonth"] for c in index_claims}
    ffsDF = spark.createDataFrame([{"DSYSRTKY": k, "ffsFirstMonth": v} for k, v in ffs_rows.items()],
                                  schema=_PRIOR_HOSP_FFS_SCHEMA)
    baseDF = baseDF.join(ffsDF, on="DSYSRTKY", how="left_outer")
    hospDF = make_real_claim_df(spark, "hospBase", hospice_stays)
    hospDF = add_through_date_info(add_admission_date_info(hospDF, "hosp"))
    return baseDF, hospDF


class TestAddHospiceIn12Months:

    ANCHOR = 20210601

    def _flags(self, spark, hospice_stays, coverage=24, claimType="ip"):
        """One index claim per hospice stay (beneficiary i gets stay i), so each stay is tested alone."""
        from cms.stays import add_hospiceIn12Months
        index_claims = [{"DSYSRTKY": i, "CLAIMNO": 100 + i, "DT": self.ANCHOR,
                         "ffsFirstMonth": _ffs_first_month(self.ANCHOR, coverage)}
                        for i in range(1, len(hospice_stays) + 1)]
        stays = [{"DSYSRTKY": i, "HSPCSTRT": s, "THRU_DT": t}
                 for i, (s, t) in enumerate(hospice_stays, start=1)]
        baseDF, hospDF = _setup_hospice_prior_dfs(spark, index_claims, stays, claimType)
        rows = add_hospiceIn12Months(baseDF, hospDF, claimType=claimType).collect()
        return [r["hospiceIn12Months"] for r in sorted(rows, key=lambda r: r["DSYSRTKY"])]

    def test_window_boundaries(self, spark):
        assert self._flags(spark, [(20200501, 20200602),   # ends at anchor-364 -> 1
                                   (20200501, 20200601),   # ends at anchor-365 -> 0
                                   (20210601, 20210630),   # starts on anchor day -> 1
                                   (20210602, 20210630),   # starts at anchor+1 -> 0
                                   (20210501, 20210701),   # running on the anchor day -> 1
                                   (20200101, 20211231)]   # covers the whole window -> 1
                           ) == [1, 0, 1, 0, 1, 1]

    def test_multiple_overlapping_stays_do_not_duplicate_base_rows(self, spark):
        from cms.stays import add_hospiceIn12Months
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "DT": self.ANCHOR,
                         "ffsFirstMonth": _ffs_first_month(self.ANCHOR, 24)}]
        stays = [{"DSYSRTKY": 1, "HSPCSTRT": 20210101, "THRU_DT": 20210131},
                 {"DSYSRTKY": 1, "HSPCSTRT": 20210101, "THRU_DT": 20210228},
                 {"DSYSRTKY": 1, "HSPCSTRT": 20210301, "THRU_DT": 20210331}]
        baseDF, hospDF = _setup_hospice_prior_dfs(spark, index_claims, stays)
        rows = add_hospiceIn12Months(baseDF, hospDF).collect()
        assert len(rows) == 1 and rows[0]["hospiceIn12Months"] == 1

    def test_other_beneficiary_hospice_is_not_counted(self, spark):
        from cms.stays import add_hospiceIn12Months
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "DT": self.ANCHOR,
                         "ffsFirstMonth": _ffs_first_month(self.ANCHOR, 24)}]
        stays = [{"DSYSRTKY": 2, "HSPCSTRT": 20210101, "THRU_DT": 20210131}]
        baseDF, hospDF = _setup_hospice_prior_dfs(spark, index_claims, stays)
        assert add_hospiceIn12Months(baseDF, hospDF).collect()[0]["hospiceIn12Months"] == 0

    def test_ffs_coverage_censoring(self, spark):
        stay = [(20210101, 20210131)]
        assert self._flags(spark, stay, coverage=11) == [None]
        assert self._flags(spark, stay, coverage=12) == [1]

    def test_null_ffsFirstMonth_is_null(self, spark):
        from cms.stays import add_hospiceIn12Months
        index_claims = [{"DSYSRTKY": 1, "CLAIMNO": 101, "DT": self.ANCHOR, "ffsFirstMonth": None}]
        stays = [{"DSYSRTKY": 1, "HSPCSTRT": 20210101, "THRU_DT": 20210131}]
        baseDF, hospDF = _setup_hospice_prior_dfs(spark, index_claims, stays)
        assert add_hospiceIn12Months(baseDF, hospDF).collect()[0]["hospiceIn12Months"] is None

    def test_op_anchors_on_through_date(self, spark):
        assert self._flags(spark, [(20200501, 20200602),   # ends at anchor-364 -> 1
                                   (20200501, 20200601),   # ends at anchor-365 -> 0
                                   (20210601, 20210630)],  # starts on anchor day -> 1
                           claimType="op") == [1, 0, 1]

    def test_unsupported_claimType_raises(self, spark):
        from cms.stays import add_hospiceIn12Months
        with pytest.raises(ValueError):
            add_hospiceIn12Months(None, None, claimType="snf")


# ============================================================
# get_clean_through_dates
# ============================================================

def _make_clean_dates_df(spark, rows, withAdmission=True):
    """rows: list of (CLAIMNO, ADMSN_DT_DAY, THRU_DT_DAY, DEATH_DT_DAY).
    When withAdmission is False the admission column is omitted entirely (op claims)."""
    if withAdmission:
        return spark.createDataFrame(rows, "CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
    return spark.createDataFrame([(c, t, d) for c, _, t, d in rows], "CLAIMNO int, THRU_DT_DAY int, DEATH_DT_DAY int")


def _clean_claimnos(df):
    from cms.base import get_clean_through_dates
    return sorted(r["CLAIMNO"] for r in get_clean_through_dates(df).collect())


class TestGetCleanThroughDates:

    def test_keeps_through_on_or_before_death_and_no_death(self, spark):
        df = _make_clean_dates_df(spark, [(1, 100, 105, 110), (2, 100, 105, 105), (3, 100, 105, None)])
        assert _clean_claimnos(df) == [1, 2, 3]

    def test_drops_through_after_death(self, spark):
        df = _make_clean_dates_df(spark, [(1, 100, 106, 105)])
        assert _clean_claimnos(df) == []

    def test_drops_admission_after_death(self, spark):
        df = _make_clean_dates_df(spark, [(1, 110, 115, 105)])
        assert _clean_claimnos(df) == []

    def test_drops_inverted_dates_with_and_without_death(self, spark):
        df = _make_clean_dates_df(spark, [(1, 105, 100, 110), (2, 105, 100, None)])
        assert _clean_claimnos(df) == []

    def test_keeps_null_admission_date(self, spark):
        # No admission date means we cannot judge the order of admission and through: keep the claim.
        df = _make_clean_dates_df(spark, [(1, None, 105, 110), (2, None, 105, None)])
        assert _clean_claimnos(df) == [1, 2]

    def test_no_admission_column_checks_through_date_only(self, spark):
        # op claims have no ADMSN_DT_DAY; the filter must not error.
        df = _make_clean_dates_df(spark, [(1, None, 105, 110), (2, None, 106, 105)], withAdmission=False)
        assert _clean_claimnos(df) == [1]

    def test_keeps_columns(self, spark):
        from cms.base import get_clean_through_dates
        df = _make_clean_dates_df(spark, [(1, 100, 105, 110)])
        assert get_clean_through_dates(df).columns == df.columns


# ============================================================
# add_death_date_info (base claims, joined from mbsf)
# ============================================================

def _death_mbsf_df(spark, rows):
    """rows: list of (DSYSRTKY, RFRNC_YR, V_DOD_SW, DEATH_DT_DAY); the other death columns follow DEATH_DT_DAY."""
    return spark.createDataFrame(
        [(d, y, v, None if day is None else 2020, day, None if day is None else 20200101 + day)
         for d, y, v, day in rows],
        "DSYSRTKY int, RFRNC_YR int, V_DOD_SW string, DEATH_DT_YEAR int, DEATH_DT_DAY int, DEATH_DT long")


class TestAddDeathDateInfo:

    def _run(self, spark, mbsf_rows, claims=((1, 11),)):
        from cms.base import add_death_date_info
        base = spark.createDataFrame(list(claims), "DSYSRTKY int, CLAIMNO int")
        return sorted(add_death_date_info(base, _death_mbsf_df(spark, mbsf_rows)).collect(), key=lambda r: r["CLAIMNO"])

    def test_adds_death_columns(self, spark):
        [row] = self._run(spark, [(1, 2020, "V", 105)])
        assert (row["DEATH_DT_YEAR"], row["DEATH_DT_DAY"], row["DEATH_DT"]) == (2020, 105, 20200206)

    def test_no_valid_death_is_null(self, spark):
        rows = self._run(spark, [(1, 2020, None, None)], claims=((1, 11), (2, 22)))
        assert [r["DEATH_DT_DAY"] for r in rows] == [None, None]

    def test_uses_latest_reference_year_and_adds_no_rows(self, spark):
        # a death date in several mbsf years: each claim keeps one row, with the latest year's death date
        rows = self._run(spark, [(1, 2019, "V", 100), (1, 2020, "V", 105), (1, 2021, "V", 105)],
                         claims=((1, 11), (1, 12)))
        assert [(r["CLAIMNO"], r["DEATH_DT_DAY"]) for r in rows] == [(11, 105), (12, 105)]


# ============================================================
# get_shortTermInpatientOrganizationClaims
# ============================================================

_FACILITY_COLUMNS = ["gachAll", "rachAll", "cahAll", "rehabilitation", "rehabilitationFromTaxonomyAll",
                     "rehabilitationFromTaxonomyPrimary", "rehabilitationFromCCN", "pediatricHospital",
                     "psychiatricHospital", "ltcHospital"]

_DROPPED_COLUMNS = ["rehabilitation", "rehabilitationFromTaxonomyAll",
                    "rehabilitationFromTaxonomyPrimary", "rehabilitationFromCCN", "pediatricHospital",
                    "psychiatricHospital", "ltcHospital"]


def _make_facility_df(spark, rows):
    """rows: list of (CLAIMNO, gachAll, rachAll, cahAll, rehabilitation, pediatricHospital,
    psychiatricHospital, ltcHospital) tuples. The remaining rehabilitation* columns are filled with 0,
    they play no role in the filter but must exist for the drop to be exercised."""
    fields = ([StructField("CLAIMNO", IntegerType(), True)] +
              [StructField(c, IntegerType(), True) for c in _FACILITY_COLUMNS])
    data = [(claimno, gach, rach, cah, rehab, 0, 0, 0, ped, psych, ltc)
            for (claimno, gach, rach, cah, rehab, ped, psych, ltc) in rows]
    return spark.createDataFrame(data, schema=StructType(fields))


class TestGetShortTermInpatientOrganizationClaims:

    def _run(self, spark, rows):
        from cms.base import add_shortTermInpatientOrganization, get_shortTermInpatientOrganizationClaims
        df = add_shortTermInpatientOrganization(_make_facility_df(spark, rows))
        return get_shortTermInpatientOrganizationClaims(df)

    def test_keeps_each_short_term_facility_type(self, spark):
        # gach, rach and cah each qualify on their own.
        rows = [(1, 1, 0, 0, 0, 0, 0, 0), (2, 0, 1, 0, 0, 0, 0, 0), (3, 0, 0, 1, 0, 0, 0, 0)]
        assert sorted(r["CLAIMNO"] for r in self._run(spark, rows).collect()) == [1, 2, 3]

    def test_drops_claim_with_no_short_term_facility_type(self, spark):
        assert self._run(spark, [(1, 0, 0, 0, 0, 0, 0, 0)]).count() == 0

    @pytest.mark.parametrize("excluded", ["rehabilitation", "pediatricHospital", "psychiatricHospital",
                                          "ltcHospital"])
    def test_drops_excluded_facility_type_even_when_short_term(self, spark, excluded):
        # A gach that is also flagged as one of the excluded types is not a short term adult facility.
        flags = {"rehabilitation": 0, "pediatricHospital": 0, "psychiatricHospital": 0, "ltcHospital": 0}
        flags[excluded] = 1
        rows = [(1, 1, 0, 0, flags["rehabilitation"], flags["pediatricHospital"],
                 flags["psychiatricHospital"], flags["ltcHospital"])]
        assert self._run(spark, rows).count() == 0

    def test_drops_facility_type_columns(self, spark):
        result = self._run(spark, [(1, 1, 0, 0, 0, 0, 0, 0)])
        for c in _DROPPED_COLUMNS:
            assert c not in result.columns, f"{c} should have been dropped"

    def test_keeps_gach_rach_cah_and_other_columns(self, spark):
        result = self._run(spark, [(1, 1, 0, 0, 0, 0, 0, 0)])
        for c in ("CLAIMNO", "gachAll", "rachAll", "cahAll"):
            assert c in result.columns

    def test_keeps_the_flag_so_it_runs_again_on_its_output(self, spark):
        from cms.base import get_shortTermInpatientOrganizationClaims
        once = self._run(spark, [(1, 1, 0, 0, 0, 0, 0, 0), (2, 0, 0, 0, 0, 0, 0, 0), (3, 1, 0, 0, 0, 0, 0, 1)])
        assert [r["shortTermInpatientOrganization"] for r in once.collect()] == [1]
        twice = get_shortTermInpatientOrganizationClaims(once)
        assert twice.columns == once.columns
        assert twice.collect() == once.collect()

    def test_without_the_flag_raises(self, spark):
        from cms.base import get_shortTermInpatientOrganizationClaims
        with pytest.raises(ValueError, match="shortTermInpatientOrganization"):
            get_shortTermInpatientOrganizationClaims(_make_facility_df(spark, [(1, 1, 0, 0, 0, 0, 0, 0)]))

    def test_mixed_rows(self, spark):
        rows = [(1, 1, 0, 0, 0, 0, 0, 0),   # gach, keep
                (2, 0, 0, 0, 0, 0, 0, 0),   # no short term type, drop
                (3, 0, 1, 0, 1, 0, 0, 0),   # rach but rehabilitation, drop
                (4, 0, 0, 1, 0, 0, 0, 0),   # cah, keep
                (5, 1, 0, 0, 0, 0, 0, 1)]   # gach but ltc, drop
        assert sorted(r["CLAIMNO"] for r in self._run(spark, rows).collect()) == [1, 4]


# ============================================================
# Tests for add_beneficiary_info
# ============================================================

def _bene_mbsf_df(spark, rows):
    """Simulates the mbsf DF post mbsf.add_beneficiary_info with the columns
    base.add_mbsf_info reads: the per-year demographics of the first join and
    the validated death columns of the second."""
    schema = ("DSYSRTKY int, RFRNC_YR int, fipsCounty string, AGE int, ffsFirstMonth int, "
              "anyEsrd int, medicaidEver int, SEX int, RACE int, rucc int, region int, "
              "maPenetration double, meanContinuousFfsAndRfrncYrForCountyYear double, "
              "medianHhIncome double, medianHhIncomeAdjusted double, medianDistanceEd double, "
              "medianDistanceIcu double, medianDistanceTrauma double, "
              "V_DOD_SW string, DEATH_DT_YEAR int, DEATH_DT_DAY int, DEATH_DT long")
    return spark.createDataFrame(rows, schema)


def _bene_mbsf_row(dsysrtky, rfrnc_yr, v_dod_sw=None, death_dt_day=None):
    death_year = 2020 if v_dod_sw == "V" else None
    death_dt = 20200415 if v_dod_sw == "V" else None
    return (dsysrtky, rfrnc_yr, "39001", 70, 1, 0, 0, 1, 1, 5, 2,
            0.3, 10.0, 60000.0, 60000.0, 5.0, 10.0, 20.0,
            v_dod_sw, death_year, death_dt_day, death_dt)


def _bene_data(spark):
    return {"cbsa": spark.createDataFrame([("36001", "39001")], "ssaCounty string, fipsCounty string"),
            "ersRucc": spark.createDataFrame([("39001", 5)], "FIPS string, RUCC_2013 int")}


class TestAddBeneficiaryInfo:
    """add_beneficiary_info is what utilities.add_preliminary_info runs on both
    the ip and the op base; op has no admission date, so claimType="op" must
    work on a DF without ADMSN_DT_DAY and must not add the admission-date
    mortality flags."""

    _LAST_OBSERVABLE_DAY = 10000

    def _op_base(self, spark, thru_dt_day=100):
        return spark.createDataFrame([(1, 2020, thru_dt_day, "36001")],
                                     "DSYSRTKY int, THRU_DT_YEAR int, THRU_DT_DAY int, ssaCounty string")

    def _run_op(self, spark, mbsf_rows, thru_dt_day=100):
        from cms.base import add_beneficiary_info
        return add_beneficiary_info(self._op_base(spark, thru_dt_day), _bene_mbsf_df(spark, mbsf_rows),
                                    _bene_data(spark), self._LAST_OBSERVABLE_DAY, claimType="op").collect()[0]

    def test_op_dead_beneficiary(self, spark):
        out = self._run_op(spark, [_bene_mbsf_row(1, 2020, v_dod_sw="V", death_dt_day=105)])
        assert out["DEATH_DT_DAY"] == 105
        assert out["daysDeadAfterThroughDate"] == 5
        assert out["90DaysAfterThroughDateDead"] == 1
        assert out["365DaysAfterThroughDateDead"] == 1

    def test_op_alive_beneficiary(self, spark):
        out = self._run_op(spark, [_bene_mbsf_row(1, 2020)])
        assert out["DEATH_DT_DAY"] is None
        assert out["daysDeadAfterThroughDate"] is None
        assert out["90DaysAfterThroughDateDead"] == 0

    def test_op_censored_window_is_null(self, spark):
        out = self._run_op(spark, [_bene_mbsf_row(1, 2020)],
                           thru_dt_day=self._LAST_OBSERVABLE_DAY - 30)
        assert out["90DaysAfterThroughDateDead"] is None

    def test_op_has_no_admission_date_flags(self, spark):
        from cms.base import add_beneficiary_info
        df = add_beneficiary_info(self._op_base(spark), _bene_mbsf_df(spark, [_bene_mbsf_row(1, 2020)]),
                                  _bene_data(spark), self._LAST_OBSERVABLE_DAY, claimType="op")
        for c in ("daysDeadAfterAdmissionDate", "30DaysAfterAdmissionDateDead",
                  "90DaysAfterAdmissionDateDead", "365DaysAfterAdmissionDateDead"):
            assert c not in df.columns

    def test_op_demographics_and_geography(self, spark):
        out = self._run_op(spark, [_bene_mbsf_row(1, 2020)])
        assert out["mbsfAge"] == 70
        assert out["mbsfSex"] == 1
        assert out["fipsCounty"] == "39001"
        assert out["fipsState"] == "39"
        assert out["rucc"] == 5
        assert out["region"] is not None

    def test_ip_adds_admission_date_flags(self, spark):
        from cms.base import add_beneficiary_info
        baseDF = spark.createDataFrame(
            [(1, 2020, 110, 100, "36001")],
            "DSYSRTKY int, THRU_DT_YEAR int, THRU_DT_DAY int, ADMSN_DT_DAY int, ssaCounty string")
        out = add_beneficiary_info(baseDF, _bene_mbsf_df(spark, [_bene_mbsf_row(1, 2020, v_dod_sw="V", death_dt_day=105)]),
                                   _bene_data(spark), self._LAST_OBSERVABLE_DAY, claimType="ip").collect()[0]
        assert out["daysDeadAfterAdmissionDate"] == 5
        assert out["30DaysAfterAdmissionDateDead"] == 1
        assert out["daysDeadAfterThroughDate"] == -5
        assert out["90DaysAfterThroughDateDead"] == 1

# ============================================================
# Dartmouth Atlas hospital referral regions
# ============================================================

class TestPrepZipToHrrDF:

    def _run(self, spark, filename, zipColumn="zipcode19"):
        from utilities import prep_zipToHrrDF
        df = spark.createDataFrame(
            [("501", "33095", "Patchogue", "NY", "301", "East Long Island", "NY")],
            f"{zipColumn} string, hsanum string, hsacity string, hsastate string, hrrnum string, hrrcity string, hrrstate string")
        return prep_zipToHrrDF(df, filename)

    def test_year_from_filename_not_header(self, spark):
        out = self._run(spark, "/DATA/DARTMOUTH-ATLAS/ZipHsaHrr21.csv").collect()[0]
        assert out["year"] == 2021

    def test_zip_renamed_and_padded(self, spark):
        df = self._run(spark, "/DATA/DARTMOUTH-ATLAS/ZipHsaHrr15.csv", zipColumn="zipcode15")
        assert "zipcode15" not in df.columns
        assert df.collect()[0]["zip"] == "00501"

    def test_numbers_are_int(self, spark):
        df = self._run(spark, "/DATA/DARTMOUTH-ATLAS/ZipHsaHrr19.csv")
        assert dict(df.dtypes)["hsanum"] == "int"
        assert dict(df.dtypes)["hrrnum"] == "int"
        assert df.collect()[0]["hrrnum"] == 301


class TestAddProviderHrrInfo:

    def _run(self, spark, claims):
        from cms.base import add_provider_hrr_info
        zipToHrrDF = spark.createDataFrame(
            [("00501", 2019, 33095, "Patchogue", "NY", 301, "East Long Island", "NY"),
             ("00501", 2020, 33099, "Elsewhere", "NY", 302, "Other", "NY")],
            "zip string, year int, hsanum int, hsacity string, hsastate string, hrrnum int, hrrcity string, hrrstate string")
        baseDF = spark.createDataFrame(claims, "CLAIMNO int, providerZip string, THRU_DT_YEAR int")
        return {r["CLAIMNO"]: r for r in add_provider_hrr_info(baseDF, zipToHrrDF).collect()}

    def test_matches_row_of_claim_year(self, spark):
        out = self._run(spark, [(1, "00501", 2019), (2, "00501", 2020)])
        assert out[1]["providerHrr"] == 301
        assert out[1]["providerHsa"] == 33095
        assert out[1]["providerHrrCity"] == "East Long Island"
        assert out[1]["providerHrrState"] == "NY"
        assert out[2]["providerHrr"] == 302

    def test_unknown_zip_is_null(self, spark):
        out = self._run(spark, [(1, "99999", 2019)])
        assert out[1]["providerHrr"] is None

    def test_year_without_crosswalk_is_null(self, spark):
        out = self._run(spark, [(1, "00501", 2013)])
        assert out[1]["providerHrr"] is None

    def test_row_count_unchanged(self, spark):
        out = self._run(spark, [(1, "00501", 2019), (2, "99999", 2019), (3, None, 2019)])
        assert len(out) == 3


# ============================================================
# add_provider_npi_info
# ============================================================

class TestAddProviderNpiInfo:

    def test_provider_address(self, spark):
        from cms.base import add_provider_npi_info
        flags = ["primaryTaxonomy", "gachPrimary", "gachAll", "rachPrimary", "rachAll", "cahPrimary", "cahAll",
                 "rehabilitationPrimary", "rehabilitationAll", "psychiatricHospital", "pediatricHospital", "ltcHospital",
                 "Provider Organization Name (Legal Business Name)", "Provider Other Organization Name"]
        parts = ["Provider First Line Business Practice Location Address",
                 "Provider Second Line Business Practice Location Address",
                 "Provider Business Practice Location Address City Name",
                 "Provider Business Practice Location Address State Name",
                 "Provider Business Practice Location Address Postal Code"]
        schema = StructType([StructField(c, StringType()) for c in ["NPI"] + flags + parts])
        npi = spark.createDataFrame([("1",) + (None,) * len(flags) + ("410 DEWEY ST", None, "WISCONSIN RAPIDS", "WI", "544941234"),
                                     ("2",) + (None,) * len(flags) + (None,) * len(parts)], schema)
        base = spark.createDataFrame([("1",), ("2",), ("3",)], "ORGNPINM string")
        rows = {r["ORGNPINM"]: r for r in add_provider_npi_info(base, npi).collect()}
        assert rows["1"]["providerAddress"] == "410 DEWEY ST,WISCONSIN RAPIDS,WI,54494"
        assert rows["1"]["providerZip"] == "54494"
        assert rows["2"]["providerAddress"] is None #every part null
        assert rows["3"]["providerAddress"] is None #not in the NPI file


# ============================================================
# add_provider_stroke_certification_info
# ============================================================

class TestAddProviderStrokeCertificationInfo:

    def test_join_on_provider(self, spark):
        from cms.base import add_provider_stroke_certification_info
        base = spark.createDataFrame([("360001", 2019), ("360001", 2020), ("360002", 2019), ("360003", 2019)],
                                     "PROVIDER string, THRU_DT_YEAR int")
        ccn = spark.createDataFrame([("360001", 2, "Advanced Comprehensive Stroke Center", 3, "current"),
                                     ("360002", 1, "Primary Stroke Center", 2, "former")],
                                    "posCcn string, jcSites int, jcBestProgram string, jcCertificationConfidence int, jcCcnSource string")
        result = add_provider_stroke_certification_info(base, ccn)
        rows = {(r["PROVIDER"], r["THRU_DT_YEAR"]): r for r in result.collect()}
        assert len(rows) == 4
        assert rows[("360001", 2019)]["providerStrokeCertification"] == "Advanced Comprehensive Stroke Center"
        assert rows[("360001", 2020)]["providerStrokeCertificationConfidence"] == 3 and rows[("360001", 2020)]["providerStrokeCertificationSites"] == 2
        assert rows[("360002", 2019)]["providerStrokeCertification"] == "Primary Stroke Center"
        assert rows[("360002", 2019)]["providerStrokeCertificationCcnSource"] == "former"
        assert rows[("360003", 2019)]["providerStrokeCertification"] is None
        assert "posCcn" not in result.columns
        assert all(c[0].islower() for c in set(result.columns) - set(base.columns))


class TestAddAhaInfo:

    def test_ahaBedsIcuPrior_is_the_survey_of_the_year_before(self, spark):
        from cms.base import add_aha_info
        base = spark.createDataFrame([("360001", 2016), ("360001", 2017), ("360002", 2017)],
                                     "PROVIDER string, THRU_DT_YEAR int")
        aha = spark.createDataFrame([("360001", 2016, 10), ("360001", 2017, 12)],
                                    "MCRNUM string, year int, ahaBedsIcu int")
        result = add_aha_info(base, aha)
        rows = {(r["PROVIDER"], r["THRU_DT_YEAR"]): (r["ahaBedsIcu"], r["ahaBedsIcuPrior"]) for r in result.collect()}
        assert result.count() == 3
        assert rows[("360001", 2017)] == (12, 10)
        # no 2015 survey loaded, so the year before is unobserved
        assert rows[("360001", 2016)] == (10, None)
        assert rows[("360002", 2017)] == (None, None)

    def test_columns_missing_before_2017_are_int_and_write_to_parquet(self, spark, tmp_path):
        from cms.base import add_aha_info
        # a survey of 2016 or earlier has no telestroke or teleICU columns, see prep_ahaDF
        base = spark.createDataFrame([("360001", 2016)], "PROVIDER string, THRU_DT_YEAR int")
        aha = spark.createDataFrame([("360001", 2016, 10)], "MCRNUM string, year int, ahaBedsIcu int")
        result = add_aha_info(base, aha)
        types = dict(result.dtypes)
        for c in ["ahaTelestrokeHos", "ahaTelestrokeSys", "ahaTelestrokeVen", "ahaTeleicuHos", "ahaTeleicuSys", "ahaTeleicuVen"]:
            assert types[c] == "int", c
        result.write.parquet(str(tmp_path / "aha"))
        assert spark.read.parquet(str(tmp_path / "aha")).first()["ahaTelestrokeHos"] is None


class TestAddLosAtXInfoClaimnoInTwoYears:
    """add_los_at_X_info when a beneficiary's 2018 and 2019 claims share a CLAIMNO (claim numbers are unique only
    within a year's file): each claim keeps one row, with the days of the stays that follow it alone."""

    def test_each_claim_keeps_its_own_los(self, spark):
        from cms.base import add_los_at_X_info
        base = spark.createDataFrame([(1, 7, 100, 105, None), (1, 7, 500, 505, None)],
                                     "DSYSRTKY int, CLAIMNO long, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
        # a 10 day hospice stay after the first claim, a 5 day one after the second
        hospice = spark.createDataFrame([(1, 110, 119), (1, 510, 514)],
                                        "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
        rows = add_los_at_X_info(base, hospice, lastObservableDay=10000).collect()
        assert sorted((r["THRU_DT_DAY"], r["losAthosp90"], r["losAthosp365"]) for r in rows) == \
               [(105, 10, 10), (505, 5, 5)]


# ============================================================
# The flags the mutation run found untested: each code list by its first and last code, each cut-off from both sides,
# and each flag's 1 and 0. The POA flags are left without direct tests, as decided.
# ============================================================

_flagColumns = {"CLAIMNO": "int", "DSYSRTKY": "int", "ORGNPINM": "bigint", "PROVIDER": "string", "PRSTATE": "string",
                "STATE_CD": "string", "PMTDNLCD": "string", "PRNCPAL_DGNS_CD": "string", "DRG_CD": "int", "HCPCS_CD": "string",
                "FAC_TYPE": "int", "STUS_CD": "int", "los": "int", "providerStateFIPS": "string", "fipsState": "string",
                "prcdrCodeAll": "array<string>", "dgnsCodeAll": "array<string>", "dgnsPoaCodeAll": "array<string>",
                **{f"ICD_DGNS_CD{x}": "string" for x in range(1, 26)}}

def _flag_df(spark, row):
    values = {"CLAIMNO": 1, "DSYSRTKY": 1, "prcdrCodeAll": [], "dgnsCodeAll": [], "dgnsPoaCodeAll": [], **row}
    return spark.createDataFrame([tuple(values.get(c) for c in _flagColumns)],
                                 ", ".join(f"{c} {t}" for c, t in _flagColumns.items()))

def _call(name, **options):
    import cms.base as baseF
    return lambda df: getattr(baseF, name)(df, **options)

def _evt_drg(df):
    import cms.base as baseF
    return baseF.add_evtDrg(baseF.add_ishStrokeDgns(df))

#(function, column, row, expected)
_flagCases = (
    [(_call("add_ishStroke", inpatient=False), "ishStroke", {"PRNCPAL_DGNS_CD": d}, e) for d, e in [("I639", 1), ("I619", 0)]] +
    [(_call("add_ishStroke"), "ishStroke", {"DRG_CD": d}, e) for d, e in [(61, 1), (62, 1), (63, 1), (60, 0), (64, 0)]] +
    [(_call("add_tiaStroke"), "tiaStroke", {"PRNCPAL_DGNS_CD": d}, e) for d, e in [("G459", 1), ("I639", 0)]] +
    [(_call("add_parkinsonsPrncpalDgns"), "parkinsonsPrncpalDgns", {"PRNCPAL_DGNS_CD": d}, e) for d, e in [("G20", 1), ("G211", 0)]] +
    [(_call("add_parkinsons"), "parkinsons", r, e) for r, e in [({"ICD_DGNS_CD1": "G20"}, 1), ({"ICD_DGNS_CD25": "G209"}, 1), ({}, 0)]] +
    [(_call("add_dbsPrcdr"), "dbsPrcdr", {"prcdrCodeAll": c}, e) for c, e in [(["00H00MZ"], 1), (["00H03MZ"], 1), ([], 0)]] +
    [(_call("add_dbsCpt"), "dbsCpt", {"HCPCS_CD": c}, e) for c, e in [("61855", 1), ("61867", 1), ("61850", 0)]] +
    [(_call(f"add_{name}"), name, {"prcdrCodeAll": c}, e)
     for name, first, last in [("intubation", "0BH17EZ", "0WHQ7YZ"), ("tracheostomy", "0B110F4", "0B114Z4"), ("peg", "0DH63UZ", "0DHA8UZ")]
     for c, e in [([first], 1), ([last], 1), ([], 0)]] +
    [(_call("add_life_sustaining_treatment_info"), "lifeSustainingTreatment", {"prcdrCodeAll": c}, e) for c, e in [(["0B110F4"], 1), ([], 0)]] +
    [(_call("add_pegDgns"), "pegDgns", {"dgnsCodeAll": c}, e) for c, e in [(["Z931"], 1), ([], 0)]] +
    [(_call("add_imv"), "imv", {"prcdrCodeAll": ["5A1955Z"]}, 1), (_call("add_endoscopy"), "endoscopy", {"prcdrCodeAll": ["3E1G88Z"]}, 1)] +
    [(_call("add_evtPrcdr"), "evtPrcdr", {"prcdrCodeAll": c}, e) for c, e in [(["03CG3ZZ"], 1), (["03CQ3ZZ"], 1), ([], 0)]] +
    [(_evt_drg, "evtDrg", {"DRG_CD": d, "PRNCPAL_DGNS_CD": "I639"}, e) for d, e in [(23, 1), (24, 1), (25, 0)]] +
    #a craniotomy code stops the DRG route, a Z982 diagnosis (a CSF drain already there) does not
    [(_evt_drg, "evtDrg", {"DRG_CD": 23, "PRNCPAL_DGNS_CD": "I639", **r}, e)
     for r, e in [({"prcdrCodeAll": ["0WW100Z"]}, 0), ({"dgnsCodeAll": ["Z982"]}, 1)]] +
    #the first and last code of each list, the three that replace table IV's codes of no ICD-10-PCS year, and Z982
    [(_call("add_ccvPrcdr"), "ccvPrcdr", {"prcdrCodeAll": c}, e)
     for c, e in [(["00J00ZZ"], 1), (["00B04ZZ"], 1), (["009600Z"], 1), (["00994ZZ"], 1),
                  (["0W910ZZ"], 1), (["0WP14YZ"], 1), (["0WW100Z"], 1), (["Z982"], 0), ([], 0)]] +
    #tpaDrg: DRGs 61-63, or 65 with a tPA procedure or diagnosis
    [(_call("add_tpa"), "tpaDrg", r, e) for r, e in [
        ({"DRG_CD": 61}, 1), ({"DRG_CD": 62}, 1), ({"DRG_CD": 63}, 1), ({"DRG_CD": 64}, 0),
        ({"DRG_CD": 65, "prcdrCodeAll": ["3E03317"]}, 1), ({"DRG_CD": 65, "dgnsCodeAll": ["Z9282"]}, 1), ({"DRG_CD": 65}, 0),
        ({"DRG_CD": 64, "prcdrCodeAll": ["3E03317"]}, 0), ({"DRG_CD": 66, "dgnsCodeAll": ["Z9282"]}, 0)]] +
    [(_call("add_tpa"), "tpa", r, e) for r, e in [({"DRG_CD": 61}, 1), ({"prcdrCodeAll": ["3E03317"]}, 1),
                                                   ({"dgnsCodeAll": ["Z9282"]}, 1), ({}, 0)]] +
    [(_call("add_tpa", inpatient=False), "tpa", {"prcdrCodeAll": c}, e) for c, e in [(["3E03317"], 1), ([], 0)]] +
    [(_call("add_tpaDgns"), "tpaDgns", {"dgnsCodeAll": c}, e) for c, e in [(["Z9282"], 1), ([], 0)]] +
    [(_call("add_tpaCpt"), "tpaCpt", {"HCPCS_CD": c}, e) for c, e in [("37195", 1), ("37202", 1), ("37200", 0)]] +
    [(_call("add_acuteRenalInjuryFailurePrcdr"), "acuteRenalInjuryFailurePrcdr", {"prcdrCodeAll": c}, e)
     for c, e in [(["5A1D70Z"], 1), (None, 0)]] +
    #CCNs: positions 3-6 of 1300-1399 are a critical access hospital, 3025-3099 or a T in position 3 a rehabilitation unit
    [(_call("add_ccnCah"), "ccnCah", {"PROVIDER": p}, e) for p, e in [("361300", 1), ("361399", 1), ("361299", 0), ("361400", 0)]] +
    [(_call("add_rehabilitationFromCCN"), "rehabilitationFromCCN", {"PROVIDER": p}, e)
     for p, e in [("363025", 1), ("363099", 1), ("363024", 0), ("363100", 0), ("36T001", 1), ("360001", 0)]] +
    [(_call("add_hospitalFromClaim"), "hospitalFromClaim", {"FAC_TYPE": f}, e) for f, e in [(1, 1), (2, 0)]] +
    [(_call("add_providerIn50StatesOrDc"), "providerIn50StatesOrDc", {"PRSTATE": s}, e) for s, e in [("36", 1), ("40", 0)]] +
    [(_call("add_ohProvider"), "ohProvider", {"PRSTATE": s}, e) for s, e in [("36", 1), ("39", 0)]] +
    [(_call("add_osu"), "osu", {"ORGNPINM": n}, e) for n, e in [(1447359997, 1), (1447359998, 0)]] +
    [(_call("add_denied"), "denied", {"PMTDNLCD": c}, e) for c, e in [("0", 1), ("00", 1), ("1", 0)]] +
    [(_call("add_cAppalachiaResident"), "cAppalachiaResident", {"STATE_CD": s}, e) for s, e in [("18", 1), ("51", 1), ("17", 0)]] +
    [(_call("add_dischargeHomeWithin2Days"), "dischargeHomeWithin2Days", {"STUS_CD": s, "los": l}, e)
     for s, l, e in [(1, 3, 1), (1, 4, 0), (2, 1, 0)]] +
    #regions by state FIPS: 06 California west, 48 Texas south, 39 Ohio midwest, 36 New York northeast
    [(_call(f), c, {k: s}, e) for f, c, k in [("add_providerRegion", "providerRegion", "providerStateFIPS"), ("add_region", "region", "fipsState")]
     for s, e in [("06", 4), ("48", 3), ("39", 2), ("36", 1), ("72", None)]])

@pytest.mark.parametrize("function, column, row, expected", _flagCases, ids=[f"{c}-{i}" for i, (_, c, _, _) in enumerate(_flagCases)])
def test_flag(spark, function, column, row, expected):
    assert function(_flag_df(spark, row)).first()[column] == expected

def test_first_and_last_claim_of_a_beneficiary(spark):
    from cms.base import add_firstClaim, add_lastClaim
    df = spark.createDataFrame([(1, 1, 100, 105), (2, 1, 200, 210), (3, 2, 150, 150)],
                               "CLAIMNO int, DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
    rows = {r["CLAIMNO"]: (r["firstClaim"], r["lastClaim"]) for r in add_lastClaim(add_firstClaim(df)).collect()}
    assert rows == {1: (1, 0), 2: (0, 1), 3: (1, 1)}

@pytest.mark.parametrize("function, flagFrom", [("get_providerIn50StatesOrDcClaims", None), ("get_septicShockPoaClaims", "dgnsPoaCodeAll")])
def test_claim_filters_keep_the_flagged_claims(spark, function, flagFrom):
    import cms.base as baseF
    if flagFrom:
        df = spark.createDataFrame([(1, ["R6521"]), (2, [])], "CLAIMNO int, dgnsPoaCodeAll array<string>")
    else:
        df = spark.createDataFrame([(1, 1), (2, 0)], "CLAIMNO int, providerIn50StatesOrDc int")
    assert [r["CLAIMNO"] for r in getattr(baseF, function)(df).collect()] == [1]

def test_majorDiagnosticOrTherapeuticOrProcedures_takes_classes_3_and_4(spark):
    from cms.base import add_majorDiagnosticOrTherapeuticOrProcedures
    classes = spark.createDataFrame([("0A", 3), ("0B", 4), ("0C", 2)], "`ICD-10-PCS-CODE` string, `PROCEDURE-CLASS` int")
    df = spark.createDataFrame([(1, ["0A"]), (2, ["0B"]), (3, ["0C"]), (4, [])], "CLAIMNO int, prcdrCodeAll array<string>")
    out = add_majorDiagnosticOrTherapeuticOrProcedures(df, classes, spark)
    assert {r["CLAIMNO"]: r["majorDiagnosticOrTherapeuticOrProcedures"] for r in out.collect()} == {1: 1, 2: 1, 3: 0, 4: 0}


# ============================================================
# Windows, cut-offs and day offsets of the stays and outcomes the mutation run found untested
# ============================================================

def _groups(value, cuts):
    return 0 if value == 0 else next((g for g, cut in enumerate(cuts, start=1) if value <= cut), None)

def date_of_day(day):
    '''The yyyymmdd int of a day number, the inverse of utilities.get_dayNumber.'''
    import datetime
    from utilities import daysInYearsPriorDict
    year = max(y for y, prior in daysInYearsPriorDict.items() if prior < day)
    return int((datetime.date(year, 1, 1) + datetime.timedelta(day - daysInYearsPriorDict[year] - 1)).strftime("%Y%m%d"))

def claims_dict(spark, ip=(), snf=(), hosp=(), hhaVisits=()):
    '''The claims dict add_days_at_home_info reads: the ip, snf and hospice stays (beneficiary, admission, through) and
    the home health visits (beneficiary, visit day), each beneficiary's on one hha claim through its last visit.'''
    stays = lambda rows: spark.createDataFrame(list(rows), "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
    through = {}
    for (b, day) in hhaVisits:
        through[b] = max(through.get(b, day), day)
    hhaBase = spark.createDataFrame([(b, b, date_of_day(t), t, 1) for b, t in through.items()],
                                    "DSYSRTKY int, CLAIMNO int, THRU_DT int, THRU_DT_DAY int, STUS_CD int")
    hhaRevenue = spark.createDataFrame([(b, b, date_of_day(through[b]), 551, date_of_day(day)) for b, day in hhaVisits],
                                       "DSYSRTKY int, CLAIMNO int, THRU_DT int, REV_CNTR int, REV_DT int")
    return {"ipBase": stays(ip), "snfBase": stays(snf), "hospBase": stays(hosp), "hhaBase": hhaBase, "hhaRevenue": hhaRevenue}

def test_days_at_home_groups_at_each_cut_off(spark):
    #homeDays from the death branch: died on DEATH_DT_DAY, admitted on day 1000 with no facility stay after, so
    #homeDays = DEATH_DT_DAY - 1000 + 1; STUS_CD 20 (died in the stay) gives 0, and a survivor 90 and 365
    from cms.base import add_days_at_home_info
    homeDays90 = [1, 30, 31, 60, 61]
    homeDays365 = [122, 123, 244, 245]
    rows = ([(1, 20, None, 0, 0)] + [(i + 2, 1, 999 + v, 1, 1) for i, v in enumerate(homeDays90)] +
            [(i + 10, 1, 999 + v, 0, 1) for i, v in enumerate(homeDays365)] + [(20, 1, None, 0, 0)])
    base = spark.createDataFrame([(1, claim, 1000, 1005, death, stus, d90, d365) for (claim, stus, death, d90, d365) in rows],
                                 "DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int, STUS_CD int, "
                                 "`90DaysAfterAdmissionDateDead` int, `365DaysAfterAdmissionDateDead` int")
    out = {r["CLAIMNO"]: r for r in add_days_at_home_info(base, claims_dict(spark), lastObservableDay=10**6).collect()}
    for claim, row in out.items():
        for kind in ("homeDays", "homeDaysIndependent"):
            (d90, d365) = (row[f"{kind}90"], row[f"{kind}365"])
            assert (row[f"{kind}90Group"], row[f"{kind}365Group"]) == (_groups(d90, [30, 60, 90]), _groups(d365, [122, 244, 365])), claim
    assert sorted(r["homeDays90"] for r in out.values()) == [0] + homeDays90 + [90] * 5
    assert sorted(r["homeDays365"] for r in out.values()) == [0] + homeDays90 + homeDays365 + [365]

def test_first_claims(spark):
    #beneficiary 1: one first claim; 2: a one-day and a longer claim at two hospitals on the first day, the one-day one is
    #first; 3: two one-day claims at two hospitals that day, order unknown, both dropped; 4: a stay in two claims at one
    #hospital, both kept; and each has a later claim, which is never first
    from cms.base import get_first_claims
    rows = [(1, 1, 100, 20200110, 20200112), (2, 1, 100, 20200301, 20200302),
            (3, 2, 100, 20200110, 20200110), (4, 2, 200, 20200110, 20200115), (5, 2, 100, 20200301, 20200302),
            (6, 3, 100, 20200110, 20200110), (7, 3, 200, 20200110, 20200110), (8, 3, 100, 20200301, 20200302),
            (9, 4, 100, 20200110, 20200112), (10, 4, 100, 20200110, 20200115), (11, 4, 100, 20200301, 20200302)]
    df = spark.createDataFrame(rows, "CLAIMNO int, DSYSRTKY int, ORGNPINM int, ADMSN_DT int, THRU_DT int")
    df = df.withColumn("ADMSN_DT_DAY", F.datediff(F.to_date(F.col("ADMSN_DT").cast("string"), "yyyyMMdd"), F.lit("2010-01-01")))
    df = df.withColumn("THRU_DT_DAY", F.datediff(F.to_date(F.col("THRU_DT").cast("string"), "yyyyMMdd"), F.lit("2010-01-01")))
    out = {r["CLAIMNO"]: (r["moreThan1ClaimsPerStay"], r["minClaimNoPerStay"]) for r in get_first_claims(df).collect()}
    assert out == {1: (0, 1), 3: (0, 3), 9: (1, 9), 10: (1, 9)}

def test_claims_per_stay_key_on_beneficiary_hospital_and_admission(spark):
    from cms.base import add_moreThan1ClaimsPerStay, filter_minClaimNoPerStay
    #claims 1 and 2 are one stay; 3, 4 and 5 differ from it in the beneficiary, the hospital and the admission date
    df = spark.createDataFrame([(1, 1, 100, 20200101), (2, 1, 100, 20200101), (3, 2, 100, 20200101), (4, 1, 200, 20200101),
                                (5, 1, 100, 20200201)], "CLAIMNO int, DSYSRTKY int, ORGNPINM int, ADMSN_DT int")
    assert {r["CLAIMNO"]: r["moreThan1ClaimsPerStay"] for r in add_moreThan1ClaimsPerStay(df).collect()} == {1: 1, 2: 1, 3: 0, 4: 0, 5: 0}
    assert sorted(r["CLAIMNO"] for r in filter_minClaimNoPerStay(df).collect()) == [1, 3, 4, 5]

#every claim type is read with its discharge date as DSCHRGDT (snf's long name NCH_BENE_DSCHRG_DT included)
@pytest.mark.parametrize("claimType", ["ip", "snf", "hha", "hosp"])
def test_discharge_date_day_and_year(spark, claimType):
    from cms.base import add_discharge_date_info
    from utilities import daysInYearsPriorDict
    #March 15 2020 is day 75 of a leap year
    row = add_discharge_date_info(spark.createDataFrame([(20200315,)], "DSCHRGDT int"), claimType=claimType).first()
    assert (row["DSCHRGDT_YEAR"], row["DSCHRGDT_DAY"]) == (2020, daysInYearsPriorDict[2020] + 75)

@pytest.mark.parametrize("column", ["hospitalizationsIn12Months", "hospitalizedIn12Months", "hospitalizationsIn6Months", "hospitalizedIn6Months"])
def test_prior_hospitalization_refuses_a_rerun(spark, column):
    from cms.base import add_prior_hospitalization_info
    base = spark.createDataFrame([(1, 1, 100, 20, 1)], f"DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, ADMSN_DT_MONTH int, {column} int")
    ip = spark.createDataFrame([], "DSYSRTKY int, THRU_DT_DAY int, shortTermInpatientOrganization int")
    with pytest.raises(ValueError, match=column):
        add_prior_hospitalization_info(base, ip)

def test_a_discharge_the_day_before_is_a_prior_hospitalization(spark):
    from cms.base import add_prior_hospitalization_info
    base = spark.createDataFrame([(1, 1, 1000, 30, 1)], "DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, ADMSN_DT_MONTH int, ffsFirstMonth int")
    ip = spark.createDataFrame([(1, 999, 1), (1, 1000, 1)], "DSYSRTKY int, THRU_DT_DAY int, shortTermInpatientOrganization int")
    row = add_prior_hospitalization_info(base, ip).first()
    assert (row["hospitalizationsIn12Months"], row["hospitalizationsIn6Months"]) == (1, 1)

def test_losDays_of_a_claim_without_an_admission_date(spark):
    from cms.base import add_losDays
    df = spark.createDataFrame([(1, 10, 12), (2, None, 12), (3, None, None)], "CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int")
    assert {r["CLAIMNO"]: r["losDays"] for r in add_losDays(df).collect()} == {1: [10, 11, 12], 2: [12], 3: None}

def test_los_at_hospice_counts_a_stay_starting_on_the_discharge_day(spark):
    #a hospice stay admitted the day the claim ends counts; the window is observed when it ends on lastObservableDay
    from cms.base import add_los_at_X_info
    base = spark.createDataFrame([(1, 7, 100, 105, None)], "DSYSRTKY int, CLAIMNO long, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
    hospice = spark.createDataFrame([(1, 105, 109)], "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int")
    row = add_los_at_X_info(base, hospice, lastObservableDay=190).first()
    assert (row["losAthosp90"], row["losAthosp365"]) == (5, None)
    #a death on the last day of the window makes it observed, whatever the data's end
    died = base.withColumn("DEATH_DT_DAY", F.lit(190))
    assert add_los_at_X_info(died, hospice, lastObservableDay=150).first()["losAthosp90"] == 5

def test_los_total_is_0_without_stays(spark):
    from cms.base import add_los_total_info
    df = spark.createDataFrame([(1, None, None)], "CLAIMNO int, losDaysAthosp90 array<int>, losDaysAthosp365 array<int>")
    row = add_los_total_info(df, X="hosp").first()
    assert (row["losAthospTotal90"], row["losAthospTotal365"]) == (0, 0)

def test_window_defaults(spark):
    from cms.base import add_XDaysFromYDAY, add_daysDeadAfterAdmissionDate, add_XDaysAfterYDateDead
    df = spark.createDataFrame([(100, 100, 150)], "ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
    assert add_XDaysFromYDAY(df).first()["90DaysFromADMSN_DT_DAY"] == 190
    assert add_XDaysAfterYDateDead(add_daysDeadAfterAdmissionDate(df), lastObservableDay=1000).first()["365DaysAfterAdmissionDateDead"] == 1

def test_clean_through_dates_keeps_a_claim_ending_on_the_death_day(spark):
    from cms.base import get_clean_through_dates
    #and a one-day claim, admitted the day it ends, is kept
    df = spark.createDataFrame([(1, 100, 105, 105), (2, 100, 106, 105), (3, 100, 100, None)],
                               "CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
    assert sorted(r["CLAIMNO"] for r in get_clean_through_dates(df).collect()) == [1, 3]

def test_afterYearClaims_leaves_out_that_year(spark):
    from cms.base import get_afterYearClaims
    df = spark.createDataFrame([(1, 2018), (2, 2019)], "CLAIMNO int, ADMSN_DT_YEAR int")
    assert [r["CLAIMNO"] for r in get_afterYearClaims(df, 2018).collect()] == [2]

@pytest.mark.parametrize("ccnRehab, taxonomy, expected", [("363025", 0, 1), ("360001", 1, 1), ("360001", 0, 0)])
def test_rehabilitation_from_the_ccn_or_the_taxonomy(spark, ccnRehab, taxonomy, expected):
    from cms.base import add_rehabilitation
    df = spark.createDataFrame([(ccnRehab, taxonomy)], "PROVIDER string, rehabilitationFromTaxonomyPrimary int")
    assert add_rehabilitation(df).first()["rehabilitation"] == expected

def test_mbsf_info_keeps_a_claim_with_no_mbsf_year(spark):
    from cms.base import add_mbsf_info
    columns = ["fipsCounty", "AGE", "ffsFirstMonth", "anyEsrd", "medicaidEver", "SEX", "RACE", "rucc", "region", "maPenetration",
               "meanContinuousFfsAndRfrncYrForCountyYear", "medianHhIncome", "medianHhIncomeAdjusted", "medianDistanceEd",
               "medianDistanceIcu", "medianDistanceTrauma"]
    mbsf = spark.createDataFrame([(1, 2019, None, None) + (None,) * len(columns)],
                                 "DSYSRTKY int, RFRNC_YR int, V_DOD_SW string, DEATH_DT int, " + ", ".join(f"{c} double" for c in columns))
    mbsf = mbsf.withColumn("DEATH_DT_DAY", F.lit(None).cast("int")).withColumn("DEATH_DT_YEAR", F.lit(None).cast("int"))
    base = spark.createDataFrame([(1, 1, 2019), (2, 1, 2020)], "CLAIMNO int, DSYSRTKY int, THRU_DT_YEAR int")
    assert sorted(r["CLAIMNO"] for r in add_mbsf_info(base, mbsf).collect()) == [1, 2]


# ============================================================
# The joins onto the claims keep every claim once: claim 1 matches the lookup, claim 2 does not
# ============================================================

_hcrisColumns = ["providerHcrisBedsIcu", "providerHcrisBedsCriticalCare", "providerHcrisBedsTotal", "providerHcrisBedDaysIcu",
                 "providerHcrisBedDaysCriticalCare", "providerHcrisBedDaysTotal", "providerHcrisResidents",
                 "providerHcrisResidentToBedRatio", "providerHcrisIsRural"]

#(function, the claims' key columns and their values for claim 1 and claim 2, the lookups (DDL, rows), column, value of
#claim 1, of claim 2)
_joinCases = [
    ("add_providerCountyName", "providerFIPS string", ("39049", "99999"), [("countyname string, fipscounty string", [("Franklin", "39049")])],
     "providerCountyName", "Franklin", None),
    ("add_provider_pos_info", "PROVIDER string", ("360001", "999999"),
     [("PRVDR_NUM string, providerFIPS string, providerStateFIPS string, GNRL_CNTL_TYPE_CD string, posCah int, posIsRural int",
       [("360001", "39049", "39", "04", 1, 0)])], "posCah", 1, None),
    ("add_provider_system_info", "PROVIDER string, THRU_DT_YEAR int", (("360001", 2019), ("360001", 2020)),
     [("ccn string, health_sys_id string, isVI int, year int", [("360001", "SYS1", 1, 2019)])], "providerSysId", "SYS1", None),
    ("add_providerCmi", "PROVIDER string, THRU_DT_YEAR int", (("360001", 2019), ("999999", 2019)),
     [("provider string, year int, casemixindex double", [("360001", 2019, 1.5)])], "providerCmi", 1.5, None),
    ("add_fipsCounty", "ssaCounty string", ("36250", "99999"), [("ssaCounty string, fipsCounty string", [("36250", "39049")])],
     "fipsCounty", "39049", None),
    ("add_countyName", "ssaCounty string", ("36250", "99999"), [("ssaCounty string, countyName string", [("36250", "Franklin")])],
     "countyName", "Franklin", None),
    ("add_rucc", "fipsCounty string", ("39049", "99999"), [("FIPS string, RUCC_2013 int", [("39049", 1)])], "rucc", 1, None),
    ("add_regional_info", "fipsCounty string", ("39049", "99999"),
     [("fipsCounty string, populationDensity double, bsOrHigher double, medianHouseholdIncome double, unemploymentRate double",
       [("39049", 100.0, 0.3, 50000.0, 0.05)])], "populationDensity", 100.0, None),
    ("add_providerMaPenetration", "providerFIPS string, THRU_DT_YEAR int", (("39049", 2019), ("39049", 2020)),
     [("FIPS string, Penetration double, Year int", [("39049", 35.0, 2019)])], "providerMaPenetration", 35.0, None),
    ("add_provider_rucc_info", "providerFIPS string", ("39049", "99999"),
     [("FIPS string, RUCC_2013 int, ruccGroup int", [("39049", 1, 1)])], "providerRucc", 1, None),
    ("add_cbi_info", "PROVIDER string", ("360001", "999999"),
     [("hospital_bed_count int, urban_location_f string, medicare_provider_number string", [(200, "Y", "360001")])],
     "hospital_bed_count", 200, None),
    ("add_cothMember", "PROVIDER string", ("360001", "999999"), [("cothMember int, `Medicare ID` string", [(1, "360001")])],
     "cothMember", 1, None),
    ("add_rbr", "PROVIDER string", ("360001", "999999"), [("`FY20 IRB` string, `Medicare ID` string", [("0.3", "360001")])],
     "rbr", 0.3, None),
    ("add_aamc_teaching_info", "PROVIDER string", ("360001", "999999"),
     [("`Medicare ID` string, aamcTeachingStatus int, aamcMajorTeachingStatus int", [("360001", 1, 1)])], "aamcTeachingStatus", 1, None),
    ("add_strokeCenterCamargo", "PROVIDER string", ("360001", "999999"), [("CCN string, strokeCenterCamargo int", [("360001", 1)])],
     "strokeCenterCamargo", 1, 0),
    ("add_acgmeXInZip", "providerZip string", ("43210", "99999"), [("siteZip string, siteNameProcessed string", [("43210", "osu")])],
     "acgmeSitesInZip", ["osu"], None),
    ("add_hcris_info", "PROVIDER string, THRU_DT_YEAR int", (("360001", 2019), ("360001", 2020)),
     [("PRVDR_NUM string, hcrisYear int, " + ", ".join(f"{c} double" for c in _hcrisColumns), [("360001", 2019) + (5.0,) * 9])],
     "providerHcrisBedsIcu", 5.0, None),
    ("add_regional_info_from_ers", "fipsCounty string", ("39049", "99999"),
     [("FIPS string, PopDensity2010 double, Ed5CollegePlusPct double", [("39049", 100.0, 30.0)]),
      ("FIPS string, UnempRate2019 double", [("39049", 4.0)]), ("FIPS string, Median_HH_Inc_ACS double", [("39049", 50000.0)])],
     "Median_HH_Inc_ACS", 50000.0, None)]

@pytest.mark.parametrize("function, keys, values, lookups, column, matched, unmatched", _joinCases, ids=[c[0] for c in _joinCases])
def test_join_keeps_every_claim_once(spark, function, keys, values, lookups, column, matched, unmatched):
    import cms.base as baseF
    rows = [(i + 1, *(v if isinstance(v, tuple) else (v,))) for i, v in enumerate(values)]
    base = spark.createDataFrame(rows, f"CLAIMNO int, {keys}")
    out = getattr(baseF, function)(base, *[spark.createDataFrame(r, ddl) for ddl, r in lookups])
    got = sorted((r["CLAIMNO"], r[column]) for r in out.collect())
    assert got == [(1, matched), (2, unmatched)]
    if function == "add_regional_info_from_ers":
        assert [r["PopDensity2010"] for r in out.orderBy("CLAIMNO").collect()] == [100.0, None]
        assert [r["UnempRate2019"] for r in out.orderBy("CLAIMNO").collect()] == [4.0, None]

def test_hcris_bed_groups(spark):
    from cms.base import add_hcris_info
    beds = [99, 100, 399, 400]
    hcris = spark.createDataFrame([(f"36000{i}", 2019) + (float(b),) * 9 for i, b in enumerate(beds)],
                                  "PRVDR_NUM string, hcrisYear int, " + ", ".join(f"{c} double" for c in _hcrisColumns))
    base = spark.createDataFrame([(i, f"36000{i}", 2019) for i in range(len(beds))], "CLAIMNO int, PROVIDER string, THRU_DT_YEAR int")
    out = {r["CLAIMNO"]: r["providerHcrisBedsTotalGroup"] for r in add_hcris_info(base, hcris).collect()}
    assert out == {0: 0, 1: 1, 2: 1, 3: 2}

def _acgme(spark, rows, sites):
    base = spark.createDataFrame(rows, "CLAIMNO int, providerName string, providerOtherName string, providerZip string")
    return base, spark.createDataFrame(sites, "siteZip string, siteNameProcessed string")

def test_acgme_site_by_name_distance_or_containment(spark):
    #within the provider's zip: a site name 3 edits from the provider's (not 4), or containing its name or other name
    from cms.base import add_acgmeX
    rows = [(1, "abcdefgh", None, "00001"), (2, "abcdefgh", None, "00002"), (3, "ohio", None, "00003"),
            (4, "zzzzzzzz", "ohio", "00004"), (5, "zzzzzzzz", None, "00005")]
    sites = [("00001", "abcdexyz"), ("00002", "abcdwxyz"), ("00003", "the ohio state"), ("00004", "the ohio state"), ("00005", "nothing alike")]
    out = add_acgmeX(*_acgme(spark, rows, sites), X="Site")
    assert {r["CLAIMNO"]: r["acgmeSite"] for r in out.collect()} == {1: 1, 2: 0, 3: 1, 4: 1, 5: 0}

def test_teaching_hospital_by_coth_rbr_or_acgme_program(spark):
    from cms.base import add_teachingHospital
    base = spark.createDataFrame([(1, "360001", "zzzzzzzz", None, "00001"), (2, "360002", "zzzzzzzz", None, "00001"),
                                  (3, "360003", "zzzzzzzz", None, "00001"), (4, "360004", "ohio", None, "00002"),
                                  (5, "360005", "zzzzzzzz", None, "00001")],
                                 "CLAIMNO int, PROVIDER string, providerName string, providerOtherName string, providerZip string")
    aamc = spark.createDataFrame([("360001", "0", 1), ("360002", "0.25", 0), ("360003", "0.24", 0), ("360004", "0", 0)],
                                 "`Medicare ID` string, `FY20 IRB` string, cothMember int")
    programs = spark.createDataFrame([("00002", "the ohio state")], "programZip string, programNameProcessed string")
    out = add_teachingHospital(base, aamc, programs)
    assert {r["CLAIMNO"]: r["teachingHospital"] for r in out.collect()} == {1: 1, 2: 1, 3: 0, 4: 1, 5: 0}

def test_death_date_is_the_latest_mbsf_year_of_each_beneficiary(spark):
    #beneficiary 1's death is in the 2018 and 2019 mbsf, beneficiary 2's in the 2018 one only
    from cms.base import add_death_date_info
    mbsf = spark.createDataFrame([(1, 2018, "V", 2019, 3650, 20191231), (1, 2019, "V", 2019, 3650, 20191231),
                                  (2, 2018, "V", 2018, 3000, 20180301)],
                                 "DSYSRTKY int, RFRNC_YR int, V_DOD_SW string, DEATH_DT_YEAR int, DEATH_DT_DAY int, DEATH_DT int")
    base = spark.createDataFrame([(1, 1), (2, 2), (3, 3)], "CLAIMNO int, DSYSRTKY int")
    out = {r["CLAIMNO"]: r["DEATH_DT_DAY"] for r in add_death_date_info(base, mbsf).collect()}
    assert out == {1: 3650, 2: 3000, 3: None}


def test_days_at_home_build_the_hha_periods_from_the_claims_dict(spark):
    #home health visits on days 1010 and 1020 (one period, the gap at most 14 days), from the dict's hhaBase and
    #hhaRevenue: its 11 days are away from independent living only; the index stay is not among the ip claims here
    from cms.base import add_days_at_home_info
    base = spark.createDataFrame([(1, 1, 1000, 1005, None, 1, 0, 0)],
                                 "DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int, STUS_CD int, "
                                 "`90DaysAfterAdmissionDateDead` int, `365DaysAfterAdmissionDateDead` int")
    row = add_days_at_home_info(base, claims_dict(spark, hhaVisits=[(1, 1010), (1, 1020)]), lastObservableDay=10**6).first()
    assert (row["homeDays90"], row["homeDaysIndependent90"], row["homeDaysIndependent365"]) == (90, 79, 354)


def test_hha_claims_get_no_admission_date(spark):
    #HHSTRTDT, the only start date of the hha claims, is empty from 2020 (CCW codebook, page 54)
    from cms.base import add_admission_date_info
    df = spark.createDataFrame([(1, 20190105)], "DSYSRTKY int, HHSTRTDT int")
    with pytest.raises(ValueError, match="get_hhaPeriods"):
        add_admission_date_info(df, claimType="hha")


# ============================================================
# Days at home as Fonarow 2016 home-time: every day from the admission day forward in an inpatient (the index stay
# included), snf or hospice stay is a day away, whenever the stay began
# ============================================================

_homeSchema = ("DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int, STUS_CD int, "
               "`90DaysAfterAdmissionDateDead` int, `365DaysAfterAdmissionDateDead` int")
_staySchema = "DSYSRTKY int, ADMSN_DT_DAY int, THRU_DT_DAY int"

def _home_days(spark, index, snf=(), hosp=(), death=None, dead90=0, dead365=0, lastObservableDay=10**6):
    '''add_days_at_home_info for one patient whose index ip stay is index (admission, through), also in the ip claims as
    in ipBase, with snf and hospice stays (admission, through).'''
    from cms.base import add_days_at_home_info
    base = spark.createDataFrame([(1, 1, *index, death, 1, dead90, dead365)], _homeSchema)
    withBeneficiary = lambda rows: [(1, a, t) for a, t in rows]
    claims = claims_dict(spark, ip=withBeneficiary([index]), snf=withBeneficiary(snf), hosp=withBeneficiary(hosp))
    return add_days_at_home_info(base, claims, lastObservableDay).first()

@pytest.mark.parametrize("index, snf, hosp, expected", [
    ((1000, 1005), [], [], 84),             #the 6 days of the index stay are away
    ((1000, 1000), [], [], 89),             #as the 1 day of a one-day stay is
    ((1000, 1005), [(1005, 1014)], [], 75), #an snf stay from the discharge day: 1000-1014, the discharge day once
    ((1000, 1005), [], [(990, 1060)], 29)], #hospice elected before the admission: 1000-1060
    ids=["sixDayStay", "oneDayStay", "snfFromDischargeDay", "hospiceUnderWay"])
def test_home_days_count_the_index_stay_and_stays_under_way(spark, index, snf, hosp, expected):
    row = _home_days(spark, index, snf, hosp)
    assert (row["homeDays90"], row["homeDaysIndependent90"]) == (expected, expected)

def test_home_days_of_a_death_in_the_window_leave_out_the_index_stay(spark):
    #admitted 1000, discharged 1005, died 1030: 31 days alive, 6 of them in hospital
    row = _home_days(spark, (1000, 1005), death=1030, dead90=1, dead365=1)
    assert (row["homeDays90"], row["homeDays365"]) == (25, 25)

def _los_at_hosp(spark, stays, admission=1000, through=1005):
    '''(losAthosp90, losAthosp365, sorted losDaysAthosp365) of a base claim admitted on admission, its hospice claims
    stays (admission, through), the base claim not among them.'''
    from cms.base import add_los_at_X_info
    base = spark.createDataFrame([(1, 7, admission, through, None)],
                                 "DSYSRTKY int, CLAIMNO long, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
    row = add_los_at_X_info(base, spark.createDataFrame([(1, a, t) for a, t in stays], _staySchema),
                            lastObservableDay=10**6).first()
    return (row["losAthosp90"], row["losAthosp365"], sorted(row["losDaysAthosp365"]))

@pytest.mark.parametrize("stay, expected", [
    ((990, 999), (0, 0)),       #ends the day before the admission
    ((990, 1000), (1, 1)),      #ends on the admission day
    ((1089, 1095), (1, 7)),     #starts on the 90 window's last day, 1089
    ((1090, 1095), (0, 6)),     #starts the day after it
    ((1360, 1370), (0, 5)),     #crosses the 365 window's end: 1360-1364
    ((1365, 1370), (0, 0)),     #starts the day after it
    ((None, 1010), (1, 1)),     #no admission date: its through day
    ((1020, 1010), (0, 0))],    #through before admission: nothing
    ids=["endsDayBefore", "endsOnAdmission", "starts90LastDay", "startsAfter90", "crosses365End", "startsAfter365",
         "noAdmissionDate", "throughBeforeAdmission"])
def test_los_counts_the_days_of_the_window(spark, stay, expected):
    assert _los_at_hosp(spark, [stay])[:2] == expected

def test_los_of_an_old_election_holds_the_window_days_only(spark):
    #a hospice election ten years back, its claim through day 1040: days 1000-1040, not a ten-year array
    assert _los_at_hosp(spark, [(1000 - 3650, 1040)]) == (41, 41, list(range(1000, 1041)))

def test_los_counts_a_day_on_two_claims_once(spark):
    assert _los_at_hosp(spark, [(1000, 1010), (1005, 1012), (1012, 1012)])[:2] == (13, 13)
