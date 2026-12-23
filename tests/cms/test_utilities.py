import pytest
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ============================================================
# Pure Python tests (no SparkSession needed)
# ============================================================

class TestYearsWithinCodeLimits:

    def test_within_limits(self):
        from cms.utilities import years_within_code_limits
        assert years_within_code_limits(2012, 2028) is True

    def test_yearI_below_min(self):
        from cms.utilities import years_within_code_limits
        assert years_within_code_limits(2009, 2020) is False

    def test_yearF_above_max(self):
        from cms.utilities import years_within_code_limits
        assert years_within_code_limits(2012, 2031) is False

    def test_exact_boundaries(self):
        from cms.utilities import years_within_code_limits, yearMin, yearMax
        assert years_within_code_limits(yearMin, yearMax) is True

    def test_both_outside(self):
        from cms.utilities import years_within_code_limits
        assert years_within_code_limits(2005, 2035) is False


class TestYearsWithinCmsDataLimits:

    def test_within_limits(self):
        from cms.utilities import years_within_cms_data_limits
        assert years_within_cms_data_limits(2012, 2022) is True

    def test_yearI_below_min(self):
        from cms.utilities import years_within_cms_data_limits
        assert years_within_cms_data_limits(2011, 2022) is False

    def test_yearF_above_max(self):
        from cms.utilities import years_within_cms_data_limits
        assert years_within_cms_data_limits(2012, 2023) is False

    def test_single_year(self):
        from cms.utilities import years_within_cms_data_limits
        assert years_within_cms_data_limits(2015, 2015) is True


class TestGetLastObservableDay:

    def test_is_the_day_before_january_1_of_the_next_year(self):
        from cms.utilities import get_lastObservableDay
        from utilities import daysInYearsPriorDict
        # Day numbers are daysInYearsPrior[year] + dayOfYear, so Jan 1 of yearF+1 is one day later.
        assert get_lastObservableDay(2021) + 1 == daysInYearsPriorDict[2022] + 1

    def test_accounts_for_leap_years(self):
        from cms.utilities import get_lastObservableDay
        assert get_lastObservableDay(2016) - get_lastObservableDay(2015) == 366  # 2016 is a leap year
        assert get_lastObservableDay(2021) - get_lastObservableDay(2020) == 365

    def test_increases_with_year(self):
        from cms.utilities import get_lastObservableDay
        days = [get_lastObservableDay(y) for y in range(2015, 2023)]
        assert days == sorted(days)


class TestGetFirstObservableDay:

    def test_is_the_day_add_through_date_info_gives_january_1(self, spark):
        from cms.utilities import get_firstObservableDay, add_through_date_info
        df = spark.createDataFrame([(20180101,), (20171231,)], ["THRU_DT"])
        (jan1, dec31) = [r["THRU_DT_DAY"] for r in add_through_date_info(df).collect()]
        assert get_firstObservableDay(2018) == jan1 == dec31 + 1


class TestGetClaimTypeClaimPart:

    def test_opBase(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("opBase") == ("op", "Base")

    def test_ipRevenue(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("ipRevenue") == ("ip", "Revenue")

    def test_carLine(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("carLine") == ("car", "Line")

    def test_snfBase(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("snfBase") == ("snf", "Base")

    def test_hhaRevenue(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("hhaRevenue") == ("hha", "Revenue")

    def test_hospBase(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("hospBase") == ("hosp", "Base")

    def test_mbsf_returns_none_part(self):
        from cms.utilities import get_claimType_claimPart
        assert get_claimType_claimPart("mbsf") == ("mbsf", None)


class TestGetFilenames:

    def test_keys_present(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2017, 2019)
        expected_keys = {"mbsf", "opBase", "opRevenue", "ipBase", "ipRevenue",
                         "snfBase", "snfRevenue", "hhaBase", "hhaRevenue",
                         "hospBase", "hospRevenue", "carBase", "carLine"}
        assert set(filenames.keys()) == expected_keys

    def test_list_lengths_match_year_range(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2017, 2019)
        n_years = 3  # 2017, 2018, 2019
        for key in filenames:
            assert len(filenames[key]) == n_years, f"{key} has {len(filenames[key])} files, expected {n_years}"

    def test_carrier_files_start_in_2016(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2015, 2017)
        assert len(filenames["ipBase"]) == 3
        for key in ["carBase", "carLine"]:
            assert [f.rsplit("_", 1)[1] for f in filenames[key]] == ["2016.parquet", "2017.parquet"]

    def test_filenames_contain_year(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2018, 2018)
        for key, flist in filenames.items():
            for f in flist:
                assert "2018" in f, f"{key}: filename {f} does not contain '2018'"

    def test_j_format_before_2016(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2014, 2015)
        for f in filenames["ipBase"]:
            assert "claimsj" in f

    def test_k_format_from_2016(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2016, 2017)
        for f in filenames["ipBase"]:
            assert "claimsk" in f

    def test_spanning_jk_transition(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2015, 2017)
        ip_files = filenames["ipBase"]
        assert len(ip_files) == 3
        assert "claimsj" in ip_files[0]  # 2015
        assert "claimsk" in ip_files[1]  # 2016
        assert "claimsk" in ip_files[2]  # 2017

    def test_carrier_starts_at_2016_when_yearI_below(self):
        """Carrier files are unavailable before 2016."""
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2014, 2017)
        # carBase J format: only 2015 would qualify but carrier starts at 2016
        # so J portion uses yearIForCarrier=2016 which is >= yearJKTransition, producing empty J list
        # K portion: 2016, 2017
        assert len(filenames["carBase"]) == 2

    def test_path_structure(self):
        from cms.utilities import get_filenames
        filenames = get_filenames("/data/cms", 2018, 2018)
        assert filenames["mbsf"][0] == "/data/cms/MBSF/MBSF_2018/mbsf_2018.parquet"
        assert filenames["ipBase"][0] == "/data/cms/INP/INP_2018/inp_claimsk_2018.parquet"
        assert filenames["opRevenue"][0] == "/data/cms/OUT/OUT_2018/out_revenuek_2018.parquet"


# ============================================================
# PySpark tests
# ============================================================

class TestEnforceShortNames:

    def test_renames_long_to_short(self, spark):
        from cms.utilities import enforce_short_names
        df = spark.createDataFrame(
            [(1, 100, 20180101)],
            ["DESY_SORT_KEY", "CLAIM_NO", "CLM_THRU_DT"]
        )
        result = enforce_short_names(df, claimType="hha", claimPart="Base")
        assert "DSYSRTKY" in result.columns
        assert "CLAIMNO" in result.columns
        assert "THRU_DT" in result.columns
        row = result.collect()[0]
        assert row["DSYSRTKY"] == 1
        assert row["CLAIMNO"] == 100

    def test_car_base_rename(self, spark):
        from cms.utilities import enforce_short_names
        df = spark.createDataFrame(
            [(1, 200)],
            ["DESY_SORT_KEY", "CLAIM_NO"]
        )
        result = enforce_short_names(df, claimType="car", claimPart="Base")
        assert "DSYSRTKY" in result.columns
        assert "CLAIMNO" in result.columns


class TestRenameLongNames:
    '''A file in the short names with one column under its long name, as the carLine files of 2018 and 2019 have LINE_NUM.'''

    def test_the_long_name_becomes_the_short_one_and_the_rest_stay(self, spark):
        from cms.utilities import rename_long_names
        df = spark.createDataFrame([(1, 7, 3, "99213")], ["DSYSRTKY", "CLAIMNO", "LINE_NUM", "HCPCS_CD"])
        result = rename_long_names(df, claimType="car", claimPart="Line")
        assert result.columns == ["DSYSRTKY", "CLAIMNO", "CLM_LN", "HCPCS_CD"]
        assert result.first()["CLM_LN"] == 3

    def test_a_short_name_already_there_is_kept(self, spark):
        from cms.utilities import rename_long_names
        df = spark.createDataFrame([(1, 3, 4)], ["DSYSRTKY", "CLM_LN", "LINE_NUM"])
        assert rename_long_names(df, claimType="car", claimPart="Line").columns == ["DSYSRTKY", "CLM_LN", "LINE_NUM"]

    def test_a_part_with_no_crosswalk_is_left_as_it_is(self, spark):
        from cms.utilities import rename_long_names
        df = spark.createDataFrame([(1, 2019)], ["DSYSRTKY", "RFRNC_YR"])
        assert rename_long_names(df, claimType="mbsf", claimPart=None).columns == ["DSYSRTKY", "RFRNC_YR"]

    def test_read_keeps_the_line_number_of_such_a_file(self, spark, tmp_path):
        from cms.utilities import read_and_prep_dataframe
        path = str(tmp_path / "carLine.parquet")
        spark.createDataFrame([(1, 7, 3, 20190105)], ["DSYSRTKY", "CLAIMNO", "LINE_NUM", "THRU_DT"]).write.parquet(path)
        assert read_and_prep_dataframe(path, "carLine", spark).first()["CLM_LN"] == 3


class TestReadDatesStoredAsDates:

    def test_snf_claims_keep_their_dates_and_day_numbers(self, spark, tmp_path):
        import datetime
        from cms.utilities import read_and_prep_dataframe, add_through_date_info
        from utilities import daysInYearsPriorDict
        #the snf files of 2019 store every date as a date
        path = str(tmp_path / "snfBase.parquet")
        spark.createDataFrame([(2, 22, datetime.date(2019, 5, 15), datetime.date(2019, 5, 5), "36", "49", "36")],
                              "DSYSRTKY int, CLAIMNO long, THRU_DT date, ADMSN_DT date, STATE_CD string, CNTY_CD string, "
                              "PRSTATE string").write.parquet(path)
        row = add_through_date_info(read_and_prep_dataframe(path, "snfBase", spark)).first()
        assert (row["THRU_DT"], row["ADMSN_DT"], row["THRU_DT_YEAR"]) == (20190515, 20190505, 2019)
        assert row["THRU_DT_DAY"] == daysInYearsPriorDict[2019] + 135


class TestPadZeros:

    def test_a_ccn_that_lost_its_leading_zero_gets_it_back(self, spark):
        from cms.utilities import pad_zeros
        df = spark.createDataFrame([(5, 10, 3, "77166"), (39, 49, 36, "360001"), (5, 10, 5, "05S001"), (5, 10, 5, None)],
                                   "STATE_CD int, CNTY_CD int, PRSTATE int, PROVIDER string")
        result = pad_zeros(df, claimType="hha", claimPart="Base")
        assert [r["PROVIDER"] for r in result.collect()] == ["077166", "360001", "05S001", None]

    def test_base_state_and_county_padded(self, spark):
        from cms.utilities import pad_zeros
        df = spark.createDataFrame(
            [(5, 10, 3)],
            ["STATE_CD", "CNTY_CD", "PRSTATE"]
        )
        result = pad_zeros(df, claimType="ip", claimPart="Base")
        row = result.collect()[0]
        assert row["STATE_CD"] == "05"
        assert row["CNTY_CD"] == "010"
        assert row["PRSTATE"] == "03"

    def test_base_carrier_no_prstate(self, spark):
        """Carrier base claims have STATE_CD and CNTY_CD but not PRSTATE padding."""
        from cms.utilities import pad_zeros
        df = spark.createDataFrame(
            [(5, 10)],
            ["STATE_CD", "CNTY_CD"]
        )
        result = pad_zeros(df, claimType="car", claimPart="Base")
        row = result.collect()[0]
        assert row["STATE_CD"] == "05"
        assert row["CNTY_CD"] == "010"

    def test_base_already_padded(self, spark):
        from cms.utilities import pad_zeros
        df = spark.createDataFrame(
            [("36", "061", "36")],
            ["STATE_CD", "CNTY_CD", "PRSTATE"]
        )
        result = pad_zeros(df, claimType="ip", claimPart="Base")
        row = result.collect()[0]
        assert row["STATE_CD"] == "36"
        assert row["CNTY_CD"] == "061"
        assert row["PRSTATE"] == "36"

    def test_mbsf_pads_state_county_and_fips(self, spark):
        from cms.utilities import pad_zeros
        cols = ["STATE_CD", "CNTY_CD"] + [f"STATE_CNTY_FIPS_CD_{x:02d}" for x in range(1, 13)]
        data = [[5, 10] + [39061] * 12]
        df = spark.createDataFrame(data, cols)
        result = pad_zeros(df, claimType="mbsf", claimPart=None)
        row = result.collect()[0]
        assert row["STATE_CD"] == "05"
        assert row["CNTY_CD"] == "010"
        assert row["STATE_CNTY_FIPS_CD_01"] == "39061"

    def test_null_state_stays_null(self, spark):
        """Null values: cast('int') on null -> null, cast('string') -> null, lpad(null) -> null."""
        from pyspark.sql.types import StructType, StructField, StringType
        from cms.utilities import pad_zeros
        schema = StructType([
            StructField("STATE_CD", StringType(), True),
            StructField("CNTY_CD", StringType(), True),
            StructField("PRSTATE", StringType(), True),
        ])
        df = spark.createDataFrame([(None, None, None)], schema=schema)
        result = pad_zeros(df, claimType="op", claimPart="Base")
        row = result.collect()[0]
        assert row["STATE_CD"] is None
        assert row["CNTY_CD"] is None
        assert row["PRSTATE"] is None

    def test_revenue_unchanged(self, spark):
        """Revenue claim parts should not be modified by pad_zeros."""
        from cms.utilities import pad_zeros
        df = spark.createDataFrame([(200, "99213")], ["REV_CNTR", "HCPCS_CD"])
        result = pad_zeros(df, claimType="ip", claimPart="Revenue")
        assert result.collect()[0]["REV_CNTR"] == 200


class TestFixYear:

    def test_two_digit_year_expanded(self, spark):
        from cms.utilities import fix_year
        df = spark.createDataFrame([(1, 15)], ["DSYSRTKY", "RFRNC_YR"])
        result = fix_year(df, claimType="mbsf", claimPart=None)
        row = result.collect()[0]
        assert row["RFRNC_YR"] == 2015

    def test_four_digit_year_unchanged(self, spark):
        from cms.utilities import fix_year
        df = spark.createDataFrame([(1, 2018)], ["DSYSRTKY", "RFRNC_YR"])
        result = fix_year(df, claimType="mbsf", claimPart=None)
        row = result.collect()[0]
        assert row["RFRNC_YR"] == 2018

    def test_non_mbsf_unchanged(self, spark):
        """fix_year only applies to mbsf; other claim types pass through."""
        from cms.utilities import fix_year
        df = spark.createDataFrame([(1, 20180101)], ["DSYSRTKY", "THRU_DT"])
        result = fix_year(df, claimType="ip", claimPart="Base")
        row = result.collect()[0]
        assert row["THRU_DT"] == 20180101

    def test_helper_column_dropped(self, spark):
        """fix_year should not leak the lengthRFRNC_YR helper column."""
        from cms.utilities import fix_year
        df = spark.createDataFrame([(1, 15)], ["DSYSRTKY", "RFRNC_YR"])
        result = fix_year(df, claimType="mbsf", claimPart=None)
        assert "lengthRFRNC_YR" not in result.columns


class TestEnforceSchema:

    def test_a_date_stored_as_a_date_becomes_its_yyyymmdd_number(self, spark):
        import datetime
        from cms.utilities import enforce_schema
        #with ANSI off a date cast to the schemas' int is null, which lost every date of the snf files of 2019
        dates = spark.createDataFrame([(1, datetime.date(2019, 1, 1), datetime.date(2020, 2, 29), "ABC001"),
                                       (2, None, datetime.date(2019, 12, 31), "ABC002")],
                                      "DSYSRTKY int, THRU_DT date, ADMSN_DT date, PROVIDER string")
        result = enforce_schema(dates, claimType="snf", claimPart="Base")
        assert dict(result.dtypes)["THRU_DT"] == "int"
        assert [(r["THRU_DT"], r["ADMSN_DT"], r["PROVIDER"]) for r in result.collect()] == \
               [(20190101, 20200229, "ABC001"), (None, 20191231, "ABC002")]
        numbers = spark.createDataFrame([(1, 20190515)], "DSYSRTKY int, THRU_DT int")
        assert enforce_schema(numbers, claimType="snf", claimPart="Base").first()["THRU_DT"] == 20190515

    def test_casts_columns_to_schema_types(self, spark):
        from cms.utilities import enforce_schema
        # opBase schema expects DSYSRTKY as IntegerType, PROVIDER as StringType, THRU_DT as IntegerType
        df = spark.createDataFrame(
            [("123", "ABC001", "20180101")],
            ["DSYSRTKY", "PROVIDER", "THRU_DT"]
        )
        result = enforce_schema(df, claimType="op", claimPart="Base")
        row = result.collect()[0]
        assert row["DSYSRTKY"] == 123
        assert row["PROVIDER"] == "ABC001"
        assert row["THRU_DT"] == 20180101

    def test_subset_of_schema_columns(self, spark):
        """DF with fewer columns than the full schema should still work."""
        from cms.utilities import enforce_schema
        df = spark.createDataFrame(
            [("999",)],
            ["DSYSRTKY"]
        )
        result = enforce_schema(df, claimType="op", claimPart="Base")
        assert result.columns == ["DSYSRTKY"]
        assert result.collect()[0]["DSYSRTKY"] == 999

    def test_non_castable_raises_error(self, spark):
        """A non-castable string raises only under ANSI SQL mode (Spark 4.x default). The OSC cluster
        runs stock Spark 3.5 with ANSI OFF, where the cast returns null instead, so skip unless ANSI is on."""
        from pyspark.sql.types import StructType, StructField, StringType
        from cms.utilities import enforce_schema
        if spark.conf.get("spark.sql.ansi.enabled", "false") != "true":
            pytest.skip("ANSI SQL mode off (stock Spark 3.5 default): non-castable cast returns null, does not raise")
        schema = StructType([StructField("DSYSRTKY", StringType(), True)])
        df = spark.createDataFrame([("abc",)], schema=schema)
        result = enforce_schema(df, claimType="op", claimPart="Base")
        with pytest.raises(Exception):
            result.collect()

    def test_mbsf_schema(self, spark):
        from cms.utilities import enforce_schema
        df = spark.createDataFrame(
            [("1", "2018", "36", "061")],
            ["DSYSRTKY", "RFRNC_YR", "STATE_CD", "CNTY_CD"]
        )
        result = enforce_schema(df, claimType="mbsf", claimPart=None)
        row = result.collect()[0]
        assert row["DSYSRTKY"] == 1
        assert row["RFRNC_YR"] == 2018
        assert row["STATE_CD"] == "36"  # StringType, stays as string
        assert row["CNTY_CD"] == "061"


class TestAddThroughDateInfo:

    def test_basic_date(self, spark):
        """Jan 15, 2017 -> THRU_DT_YEAR=2017, THRU_DT_MONTH and THRU_DT_DAY computed."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20170115,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        assert row["THRU_DT_YEAR"] == 2017
        # Jan 15 is day 15 of the year
        expected_day = daysInYearsPriorDict[2017] + 15
        assert row["THRU_DT_DAY"] == expected_day

    def test_leap_year_feb29(self, spark):
        """Feb 29, 2016 (leap year) -> day 60 of 2016."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20160229,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        assert row["THRU_DT_YEAR"] == 2016
        expected_day = daysInYearsPriorDict[2016] + 60  # day 60 of leap year
        assert row["THRU_DT_DAY"] == expected_day

    def test_non_leap_year_mar1(self, spark):
        """Mar 1, 2017 (non-leap) -> day 60 of 2017."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20170301,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        assert row["THRU_DT_YEAR"] == 2017
        expected_day = daysInYearsPriorDict[2017] + 60  # day 60 of non-leap year
        assert row["THRU_DT_DAY"] == expected_day

    def test_dec31_leap_year(self, spark):
        """Dec 31, 2016 -> day 366 of 2016."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20161231,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        expected_day = daysInYearsPriorDict[2016] + 366
        assert row["THRU_DT_DAY"] == expected_day

    def test_dec31_non_leap_year(self, spark):
        """Dec 31, 2017 -> day 365 of 2017."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20171231,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        expected_day = daysInYearsPriorDict[2017] + 365
        assert row["THRU_DT_DAY"] == expected_day

    def test_jan1(self, spark):
        """Jan 1, 2018 -> day 1 of 2018."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame([(20180101,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        expected_day = daysInYearsPriorDict[2018] + 1
        assert row["THRU_DT_DAY"] == expected_day

    def test_output_columns(self, spark):
        """Verify output columns: THRU_DT_YEAR, THRU_DT_MONTH, THRU_DT_DAY added; helper columns dropped."""
        from cms.utilities import add_through_date_info
        df = spark.createDataFrame([(20180601,)], ["THRU_DT"])
        result = add_through_date_info(df)
        assert "THRU_DT_YEAR" in result.columns
        assert "THRU_DT_MONTH" in result.columns
        assert "THRU_DT_DAY" in result.columns
        # intermediate columns should be dropped
        assert "THRU_DT_DAYOFYEAR" not in result.columns
        assert "THRU_DT_DAYSINYEARSPRIOR" not in result.columns
        assert "THRU_DT_MONTHOFYEAR" not in result.columns
        assert "THRU_DT_MONTHSINYEARSPRIOR" not in result.columns

    def test_month_calculation(self, spark):
        """June 2018 -> THRU_DT_MONTH = monthsInYearsPrior[2018] + 6."""
        from cms.utilities import add_through_date_info
        from utilities import monthsInYearsPriorDict
        df = spark.createDataFrame([(20180615,)], ["THRU_DT"])
        result = add_through_date_info(df)
        row = result.collect()[0]
        expected_month = monthsInYearsPriorDict[2018] + 6
        assert row["THRU_DT_MONTH"] == expected_month

    def test_multiple_rows(self, spark):
        """Process multiple rows at once."""
        from cms.utilities import add_through_date_info
        from utilities import daysInYearsPriorDict
        df = spark.createDataFrame(
            [(20170101,), (20180601,), (20160229,)],
            ["THRU_DT"]
        )
        result = add_through_date_info(df)
        assert result.count() == 3
        rows = {r["THRU_DT"]: r for r in result.collect()}
        assert rows[20170101]["THRU_DT_YEAR"] == 2017
        assert rows[20180601]["THRU_DT_YEAR"] == 2018
        assert rows[20160229]["THRU_DT_YEAR"] == 2016

    def test_consecutive_days_across_year_boundary(self, spark):
        """Dec 31 2017 and Jan 1 2018 should be exactly 1 day apart."""
        from cms.utilities import add_through_date_info
        df = spark.createDataFrame(
            [(20171231,), (20180101,)],
            ["THRU_DT"]
        )
        result = add_through_date_info(df)
        rows = {r["THRU_DT"]: r for r in result.collect()}
        assert rows[20180101]["THRU_DT_DAY"] - rows[20171231]["THRU_DT_DAY"] == 1


class TestWriteAndReadParquet:

    def test_returns_the_rows_written(self, spark, tmp_path):
        from utilities import write_and_read_parquet
        df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"])
        result = write_and_read_parquet(df, str(tmp_path / "df.parquet"))
        assert sorted(result.collect()) == sorted(df.collect())

    def test_read_back_has_no_lineage(self, spark, tmp_path):
        from utilities import write_and_read_parquet
        df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"]).filter("id > 1")
        result = write_and_read_parquet(df, str(tmp_path / "df.parquet"))
        assert "Filter" not in result._jdf.queryExecution().analyzed().toString()

    def test_overwrites_an_existing_path(self, spark, tmp_path):
        from utilities import write_and_read_parquet
        path = str(tmp_path / "df.parquet")
        write_and_read_parquet(spark.createDataFrame([(1,)], ["id"]), path)
        result = write_and_read_parquet(spark.createDataFrame([(2,)], ["id"]), path)
        assert [r["id"] for r in result.collect()] == [2]


class TestGetCountyShapefile:

    def test_the_path_under_pathToData_and_not_loaded_by_get_data(self):
        from utilities import get_county_shapefile, get_filenames
        assert get_county_shapefile("/data") == "/data/tl2021county/tl_2021_us_county.shp"
        assert not [k for k, paths in get_filenames("/data", "/aha", 2018, 2019).items() if any(p.endswith(".shp") for p in paths)]


class TestGetCountyGeojson:

    def test_downloads_and_parses_with_a_timeout(self, monkeypatch):
        import io
        import utilities
        calls = []
        def fake_urlopen(url, timeout=None):
            calls.append((url, timeout))
            return io.BytesIO(b'{"type": "FeatureCollection", "features": [{"id": "39049"}]}')
        monkeypatch.setattr(utilities, "urlopen", fake_urlopen)
        result = utilities.get_county_geojson()
        assert result == {"type": "FeatureCollection", "features": [{"id": "39049"}]}
        assert calls == [("https://raw.githubusercontent.com/plotly/datasets/master/geojson-counties-fips.json", 60)]

    def test_not_among_the_files_get_data_reads(self):
        from utilities import get_filenames
        assert "geojsonCounty" not in get_filenames("/data", "/aha", 2018, 2019)


class TestPrintElapsed:

    def test_prints_step_and_total_minutes_rounded_on_one_line(self, monkeypatch, capsys):
        import utilities
        monkeypatch.setattr(utilities.time, "time", lambda: 1000 + 25.4 * 60)
        utilities.print_elapsed(1000, 1000 + 13.6 * 60)
        assert capsys.readouterr().out == "done...12 min (25 min total)\n"

    def test_label(self, monkeypatch, capsys):
        import utilities
        monkeypatch.setattr(utilities.time, "time", lambda: 120)
        utilities.print_elapsed(0, 0, label="revenue summary")
        assert capsys.readouterr().out == "revenue summary...2 min (2 min total)\n"

    def test_returns_now_for_the_next_step(self, monkeypatch, capsys):
        import utilities
        monkeypatch.setattr(utilities.time, "time", lambda: 1234.5)
        assert utilities.print_elapsed(0, 0) == 1234.5


class TestGetLookups:

    def _hha(self, spark, beneficiaries):
        '''hhaBase and hhaRevenue of a claim through 20 March 2019 for each beneficiary, two visit lines, each with a
        column no reader uses.'''
        return {"hhaBase": spark.createDataFrame([(b, b, 20190320, 1000, 1, "x") for b in beneficiaries],
                                                 "DSYSRTKY int, CLAIMNO int, THRU_DT int, THRU_DT_DAY int, STUS_CD int, EXTRA string"),
                "hhaRevenue": spark.createDataFrame([(b, b, 20190320, 551, d, "x") for b in beneficiaries
                                                     for d in (20190301, 20190310)],
                                                    "DSYSRTKY int, CLAIMNO int, THRU_DT int, REV_CNTR int, REV_DT int, EXTRA string")}

    def test_keeps_the_beneficiaries_claims_and_the_lookup_columns(self, spark):
        from cms.utilities import get_lookups, lookupColumns
        # every base has every lookup column plus one no reader uses; 2 claims of beneficiary 1, 1 of beneficiary 2
        schema = StructType([StructField(c, IntegerType(), True) for c in ("DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY")] +
                            [StructField(f"ICD_DGNS_CD{i}", StringType(), True) for i in range(1, 26)] +
                            [StructField("shortTermInpatientOrganization", IntegerType(), True),
                             StructField("EXTRA", StringType(), True)])
        rows = [(b, d, d) + (None,) * 25 + (1, "x") for b, d in [(1, 10), (1, 20), (2, 10)]]
        hha = self._hha(spark, (1, 2))
        cmsDFS = {**{k: spark.createDataFrame(rows, schema=schema) for k in lookupColumns if k not in hha}, **hha}
        # a beneficiary listed twice does not duplicate claims
        lookups = get_lookups(cmsDFS, spark.createDataFrame([(1,), (1,)], "DSYSRTKY int"))
        # claim tables only, keyed like cmsDFS, each with its lookup columns and beneficiary 1's rows
        assert set(lookups) == set(lookupColumns)
        for k in lookupColumns:
            assert lookups[k].columns == lookupColumns[k], k
            assert {r["DSYSRTKY"] for r in lookups[k].collect()} == {1}, k
        for k in set(lookupColumns) - set(hha):
            assert sorted((r["DSYSRTKY"], r["THRU_DT_DAY"]) for r in lookups[k].collect()) == [(1, 10), (1, 20)]
        assert (lookups["hhaBase"].count(), lookups["hhaRevenue"].count()) == (1, 2)

    def test_the_comorbidity_lookups_keep_every_diagnosis(self, spark):
        # comorbidities.get_dayDgnsDF reads the 25 diagnosis columns of the ip and op lookups, the first as the principal
        from cms.utilities import get_lookups, lookupColumns
        from cms.comorbidities import get_dayDgnsDF
        columns = ["DSYSRTKY", "ADMSN_DT_DAY", "THRU_DT_DAY", "shortTermInpatientOrganization"]
        dgns = [f"ICD_DGNS_CD{i}" for i in range(1, 26)]
        base = spark.createDataFrame([(1, 10, 12, 1) + tuple(f"D{i}" for i in range(1, 26))],
                                     ", ".join([f"{c} int" for c in columns] + [f"{c} string" for c in dgns]))
        hha = self._hha(spark, (1,))
        lookups = get_lookups({**{k: base for k in lookupColumns if k not in hha}, **hha},
                              spark.createDataFrame([(1,)], "DSYSRTKY int"))
        for k in ["ipBase", "opBase"]:
            codes = [(s["dgnsCode"], s["principal"]) for s in get_dayDgnsDF(lookups[k]).first()["dayDgnsStruct"]]
            assert codes == [(f"D{i}", int(i == 1)) for i in range(1, 26)], k


class TestAddPreliminaryInfo:
    # which steps each claim type and part gets: every step is a stub that marks the dataframe it ran on, with the
    # claimType it was given as the mark (empty when none). A step on the wrong part changes every analysis built on
    # get_cms_data; only test_end_to_end ran this routing before, and mutation testing leaves it out

    _steps = {"baseF": ["add_ssaCounty", "add_admission_date_info", "add_losDays", "add_discharge_date_info",
                        "add_prcdrCodeAll", "add_dgnsCodeAll", "add_poaCodeAll", "add_dgnsPoaCodeAll",
                        "add_provider_info", "add_los", "add_beneficiary_info", "add_diedInVisit",
                        "add_dischargeHomeWithin2Days", "add_transferToIn", "add_transferFromDifferentFacility",
                        "add_shortTermInpatientOrganization", "add_denied"],
              "lineF": ["add_level1HCPCS_CD", "add_allowed"],
              "mbsfF": ["add_beneficiary_info"],
              "cmsUtilitiesF": ["add_through_date_info"]}

    def _run(self, spark, monkeypatch):
        '''add_preliminary_info on one row per part, in get_filenames' order (mbsf first); returns the marks on each
        output, the calls of every stub and the dataframes add_probablyDead was given.'''
        import pyspark.sql.functions as F
        import cms.utilities as cmsUtilitiesF
        modules = {"baseF": cmsUtilitiesF.baseF, "lineF": cmsUtilitiesF.lineF, "mbsfF": cmsUtilitiesF.mbsfF,
                   "cmsUtilitiesF": cmsUtilitiesF}
        calls = []

        def stub(mark):
            def step(df, *args, **kwargs):
                calls.append((mark, df, args, kwargs))
                return df.withColumn(mark, F.lit(kwargs.get("claimType", "")))
            return step

        for module, names in self._steps.items():
            for name in names:
                monkeypatch.setattr(modules[module], name, stub(f"{module}_{name}"))
        probablyDead = []

        def add_probablyDead(*dfs):
            probablyDead.extend(dfs)
            return dfs[0].withColumn("mbsfF_add_probablyDead", F.lit(""))

        monkeypatch.setattr(cmsUtilitiesF.mbsfF, "add_probablyDead", add_probablyDead)
        dataframes = {k: spark.createDataFrame([(1,)], "DSYSRTKY int")
                      for k in cmsUtilitiesF.get_filenames("/cms", 2018, 2019)}
        out = cmsUtilitiesF.add_preliminary_info(dataframes, {}, 400, firstObservableDay=10)
        marks = {k: {c: v for c, v in df.first().asDict().items() if c != "DSYSRTKY"} for k, df in out.items()}
        return marks, calls, probablyDead

    def test_each_part_gets_its_steps(self, spark, monkeypatch):
        (marks, _, _) = self._run(spark, monkeypatch)
        every = {"cmsUtilitiesF_add_through_date_info": "", "firstObservableDay": 10, "lastObservableDay": 400,
                 "baseF_add_ssaCounty": ""}
        stay = lambda claimType: {"baseF_add_admission_date_info": claimType, "baseF_add_losDays": ""}
        codes = {"baseF_add_prcdrCodeAll": "", "baseF_add_dgnsCodeAll": "", "baseF_add_provider_info": "",
                 "baseF_add_shortTermInpatientOrganization": "", "baseF_add_transferToIn": ""}
        expected = {"ipBase": {**every, **stay("ip"), **codes, "baseF_add_discharge_date_info": "ip",
                               "baseF_add_poaCodeAll": "", "baseF_add_dgnsPoaCodeAll": "", "baseF_add_los": "",
                               "baseF_add_beneficiary_info": "ip", "baseF_add_diedInVisit": "",
                               "baseF_add_dischargeHomeWithin2Days": "", "baseF_add_transferFromDifferentFacility": ""},
                    "opBase": {**every, **codes, "baseF_add_beneficiary_info": "op"},
                    #no hha admission date or losDays: HHSTRTDT is empty from 2020 (stays.get_hhaPeriods)
                    "snfBase": {**every, **stay("snf")}, "hhaBase": every,
                    "hospBase": {**every, **stay("hosp")}, "carBase": {**every, "baseF_add_denied": ""},
                    "carLine": {"lineF_add_level1HCPCS_CD": "", "lineF_add_allowed": "",
                                "cmsUtilitiesF_add_through_date_info": ""},
                    **{f"{t}Revenue": {} for t in ["ip", "op", "snf", "hha", "hosp"]},
                    "mbsf": {"mbsfF_add_beneficiary_info": "", "mbsfF_add_probablyDead": ""}}
        assert marks == expected

    def test_the_claims_get_the_mbsf_with_its_beneficiary_info(self, spark, monkeypatch):
        # mbsf comes first in get_filenames so that the ip and op claims are joined to it after its own step
        (_, calls, _) = self._run(spark, monkeypatch)
        given = {kwargs["claimType"]: (args[0].columns, args[2]) for (mark, _, args, kwargs) in calls
                 if mark == "baseF_add_beneficiary_info"}
        assert set(given) == {"ip", "op"}
        for claimType, (mbsfColumns, lastObservableDay) in given.items():
            assert "mbsfF_add_beneficiary_info" in mbsfColumns and lastObservableDay == 400, claimType

    def test_add_probablyDead_gets_the_mbsf_and_the_five_stay_bases_after_their_steps(self, spark, monkeypatch):
        (_, _, probablyDead) = self._run(spark, monkeypatch)
        assert len(probablyDead) == 6
        assert "mbsfF_add_beneficiary_info" in probablyDead[0].columns
        assert probablyDead[1].first()["baseF_add_discharge_date_info"] == "ip"
        assert probablyDead[2].first()["baseF_add_beneficiary_info"] == "op"
        assert [df.first()["baseF_add_admission_date_info"] for df in probablyDead[3:5]] == ["snf", "hosp"]
        assert "baseF_add_ssaCounty" in probablyDead[5].columns and "baseF_add_admission_date_info" not in probablyDead[5].columns


class TestGetCmsDataYears:
    # get_cms_data checks the years before it reads a file; read_data is replaced by one that stops it there

    class _Read(Exception):
        pass

    def _get_cms_data(self, monkeypatch, yearI, yearF):
        import cms.utilities as cmsUtilitiesF

        def read_data(*args, **kwargs):
            raise self._Read()

        monkeypatch.setattr(cmsUtilitiesF, "read_data", read_data)
        cmsUtilitiesF.get_cms_data("/cms", yearI, yearF, None, {})

    def test_years_the_code_does_not_cover(self, monkeypatch):
        from utilities import yearMin
        with pytest.raises(ValueError, match="code was not designed"):
            self._get_cms_data(monkeypatch, yearMin - 1, 2019)

    def test_years_without_cms_data(self, monkeypatch):
        from cms.utilities import yearMinWithCMSData
        with pytest.raises(ValueError, match="CMS data not available"):
            self._get_cms_data(monkeypatch, yearMinWithCMSData - 1, 2019)

    @pytest.mark.parametrize("yearI, warned", [(2015, True), (2016, False)])
    def test_years_before_2016_are_read_with_a_warning(self, monkeypatch, capsys, yearI, warned):
        with pytest.raises(self._Read):
            self._get_cms_data(monkeypatch, yearI, 2019)
        assert ("ICD10-only codebase" in capsys.readouterr().out) == warned


class TestCarrierFilesFrom2016:

    @pytest.mark.parametrize("yearI, first", [(2015, 2016), (2016, 2016), (2017, 2017)])
    def test_the_carrier_files_start_in_2016_at_the_earliest(self, yearI, first):
        # the 2015 carrier files are not available
        from cms.utilities import get_filenames
        filenames = get_filenames("/cms", yearI, 2019)
        for part in ["carBase", "carLine"]:
            assert [int(p[-12:-8]) for p in filenames[part]] == list(range(first, 2020)), part


class TestPrepAhaDF:
    # AHA CSVs are read with no inferSchema, so every raw column arrives as a string.
    # prep_ahaDF must cast the numeric ones back; ahaBedsIcu had no cast and leaked out as a
    # string, forcing downstream R scripts to as.double() it. These tests lock in the int cast.

    # All raw columns prep_ahaDF references on the year<=2016 path, supplied as strings like the CSV read.
    AHA_COLS = ["MAPP3", "MAPP5", "MAPP8", "MAPP18", "BDH", "HOSPBD",
                "FTERES", "LAT", "LONG", "MSICBD", "MSICHOS", "CBSATYPE", "CNTRL", "MHSMEMB"]

    def _row(self, msicbd):
        # Representative string values; only MSICBD varies across tests.
        return [("1", "1", "1", "1", "150", "200", "10", "40.0", "-83.0",
                 msicbd, "1", "Metro", "23", "1")]

    def test_ahaBedsIcu_is_int_not_string(self, spark):
        from utilities import prep_ahaDF
        df = spark.createDataFrame(self._row("20"), self.AHA_COLS)
        result = prep_ahaDF(df, "FY2016 ASDB")
        assert dict(result.dtypes)["ahaBedsIcu"] == "int"
        assert result.collect()[0]["ahaBedsIcu"] == 20

    def test_ahaIcuHos_is_int_flag(self, spark):
        from utilities import prep_ahaDF
        df = spark.createDataFrame(self._row("20"), self.AHA_COLS)
        result = prep_ahaDF(df, "FY2016 ASDB")
        assert dict(result.dtypes)["ahaIcuHos"] == "int"
        assert result.collect()[0]["ahaIcuHos"] == 1

    def test_ahaBedsIcu_casts_multiple_rows(self, spark):
        from utilities import prep_ahaDF
        df = spark.createDataFrame(
            self._row("20") + self._row("305") + self._row("0"),
            self.AHA_COLS,
        )
        result = prep_ahaDF(df, "FY2016 ASDB")
        assert dict(result.dtypes)["ahaBedsIcu"] == "int"
        assert sorted(r["ahaBedsIcu"] for r in result.collect()) == [0, 20, 305]


class TestGetHcrisDF:
    # A few providers fill the Worksheet S-3 Part I bed count cell with a number that is not a bed
    # count (360044 filed 1594784 beds for FY2020), so get_hcrisDF checks that cell against the Bed
    # Days Available cell beside it and replaces a count more than 5 times too large. These tests
    # build a one year HOSP10FY2019 tree of the two headerless CSVs the function reads.

    YEAR = 2019
    # 01/01/2019-12/31/2019, so hcrisReportDays is 365 and every bed days cell below is beds x 365.
    RPT_FIELDS = ["{rec}", "9", "{prov}", "", "2", "01/01/2019", "12/31/2019", "08/31/2021",
                  "N", "N", "M", "02001", "4", "08/26/2021", "F", "08/26/2021", "", "04/29/2020"]

    def _build(self, spark, tmp_path, reports, extraCells=None, **kwargs):
        # reports: {provider: [(bedsCell, bedDaysCell), ...]} as filed on line 14 column 2 and 3,
        # a None meaning the provider filed no such cell.
        # extraCells: {provider: [(worksheet, line, column, value), ...]} for any other cell.
        folder = tmp_path / f"HOSP10FY{self.YEAR}"
        folder.mkdir()
        rptRows, nmrcRows = [], []
        for rec, (prov, cells) in enumerate(reports.items(), start=600000):
            rptRows.append(",".join(f.format(rec=rec, prov=prov) for f in self.RPT_FIELDS))
            beds, bedDays = cells
            if beds is not None:
                nmrcRows.append(f"{rec},S300001,01400,00200,{beds}")
            if bedDays is not None:
                nmrcRows.append(f"{rec},S300001,01400,00300,{bedDays}")
            for (wksht, line, clmn, val) in (extraCells or {}).get(prov, []):
                nmrcRows.append(f"{rec},{wksht},{line},{clmn},{val}")
        (folder / f"HOSP10_{self.YEAR}_rpt.csv").write_text("\n".join(rptRows) + "\n")
        (folder / f"HOSP10_{self.YEAR}_nmrc.csv").write_text("\n".join(nmrcRows) + "\n")

        from utilities import get_hcrisDF
        df = get_hcrisDF(spark, str(tmp_path), yearInitial=self.YEAR, yearFinal=self.YEAR, **kwargs)
        self.rows = {r["PRVDR_NUM"]: r for r in df.collect()}
        return {prov: r["providerHcrisBedsTotal"] for prov, r in self.rows.items()}

    def test_count_consistent_with_bed_days_is_kept(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"131316": (21, 7665)})
        assert beds["131316"] == 21

    def test_count_far_above_bed_days_is_replaced(self, spark, tmp_path):
        # 131316 as it actually filed FY2019: 52913 beds beside the 7665 bed days of a 21 bed hospital.
        beds = self._build(spark, tmp_path, {"131316": (52913, 7665)})
        assert beds["131316"] == 21

    def test_count_far_below_bed_days_is_kept(self, spark, tmp_path):
        # The other direction is the bed days cell being wrong, so the count must survive it.
        beds = self._build(spark, tmp_path, {"050058": (38, 98915)})
        assert beds["050058"] == 38

    def test_count_within_five_times_bed_days_is_kept(self, spark, tmp_path):
        # 100079 opened beds partway through the year: 524 at the end against bed days implying 325.
        beds = self._build(spark, tmp_path, {"100079": (524, 118660)})
        assert beds["100079"] == 524

    def test_count_without_bed_days_is_kept(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"360044": (40, None)})
        assert beds["360044"] == 40

    def test_count_with_zero_bed_days_is_kept(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"040011": (41, 0)})
        assert beds["040011"] == 41

    def test_count_is_kept_when_bed_days_imply_less_than_one_bed(self, spark, tmp_path):
        # 040011 as it filed FY2016: 41 beds against 6 bed days for the year. A hospital open six bed
        # days is the less believable of the two cells, so the count stands rather than becoming 0 or 1.
        beds = self._build(spark, tmp_path, {"040011": (41, 6)})
        assert beds["040011"] == 41

    def test_replacement_never_comes_out_as_no_beds(self, spark, tmp_path):
        # 020026 files 1 bed against 1 bed day every year; 0 is reserved for filing no such line at all.
        beds = self._build(spark, tmp_path, {"020026": (1, 1)})
        assert beds["020026"] == 1

    def test_replacement_is_rounded_to_a_whole_bed(self, spark, tmp_path):
        # 36135 bed days over 365 days is 99.0, and a count is only ever a whole number of beds.
        beds = self._build(spark, tmp_path, {"370215": (28401, 36135)})
        assert beds["370215"] == 99

    def test_bed_days_alone_does_not_invent_a_count(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"131316": (21, 7665), "370215": (None, 36135)})
        assert beds == {"131316": 21}

    def test_bed_days_are_kept_as_a_column(self, spark, tmp_path):
        self._build(spark, tmp_path, {"131316": (52913, 7665)})
        assert self.rows["131316"]["providerHcrisBedDaysTotal"] == 7665

    def test_bed_days_are_long_not_int(self, spark, tmp_path):
        # A garbage bed days cell is 365 times a garbage bed count, so this column must not overflow:
        # 364036 filed 1098010950 for FY2016, half the int limit already.
        self._build(spark, tmp_path, {"364036": (30, 1098010950)})
        assert self.rows["364036"]["providerHcrisBedDaysTotal"] == 1098010950

    def test_reports_after_lastCompleteYear_are_dropped(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"131316": (21, 7665)}, lastCompleteYear=2018)
        assert beds == {}

    def test_lastCompleteYear_none_keeps_every_year(self, spark, tmp_path):
        beds = self._build(spark, tmp_path, {"131316": (21, 7665)}, lastCompleteYear=None)
        assert beds == {"131316": 21}

    def test_resident_to_bed_ratio_is_read_from_worksheet_e_part_a_line_19(self, spark, tmp_path):
        # Line 20 is the prior year ratio and must not be picked up in place of line 19.
        self._build(spark, tmp_path, {"360180": (1200, 438000)},
                    extraCells={"360180": [("S300001", "02700", "00900", 1500.25),
                                           ("E00A18A", "01900", "00100", 0.712345),
                                           ("E00A18A", "02000", "00100", 0.698)]})
        assert self.rows["360180"]["providerHcrisResidentToBedRatio"] == pytest.approx(0.712345)

    def test_resident_to_bed_ratio_is_zero_without_residents(self, spark, tmp_path):
        self._build(spark, tmp_path, {"131316": (21, 7665)})
        assert self.rows["131316"]["providerHcrisResidentToBedRatio"] == 0.0

    def test_resident_to_bed_ratio_is_null_with_residents_but_no_ime_lines(self, spark, tmp_path):
        self._build(spark, tmp_path, {"131316": (21, 7665)},
                    extraCells={"131316": [("S300001", "02700", "00900", 3.5)]})
        assert self.rows["131316"]["providerHcrisResidentToBedRatio"] is None


class TestPrepAdiDF:

    def test_suppression_codes_are_null_and_ranks_ints(self, spark):
        from utilities import prep_adiDF
        df = spark.createDataFrame([("010010201001", "20", "3"), ("010010201002", "90", "10"), ("010010202001", "GQ", "GQ"),
                                    ("010010202002", "PH", "QDI")], "FIPS string, ADI_NATRANK string, ADI_STATERNK string")
        result = prep_adiDF(df)
        rows = {r["FIPS"]: r for r in result.collect()}
        assert rows["010010201001"]["adiNatRank"] == 20 and rows["010010201001"]["adiNatRankGroup"] == 4
        assert rows["010010201002"]["adiStaRank"] == 10 and rows["010010201002"]["adiNatRankGroup"] == 1
        assert rows["010010202001"]["adiNatRank"] is None and rows["010010202001"]["adiNatRankGroup"] is None
        assert rows["010010202002"]["adiStaRank"] is None
        assert dict(result.dtypes)["adiNatRank"] == "int" and dict(result.dtypes)["adiStaRank"] == "int"
        assert "adiStaRankGroup" not in result.columns


class TestAddAdiInfo:

    def _adi(self, spark):
        from utilities import prep_adiDF
        return prep_adiDF(spark.createDataFrame([("390490040001", "55", "6"), ("551410113003", "GQ", "GQ")],
                                                "FIPS string, ADI_NATRANK string, ADI_STATERNK string"))

    def test_default_block_group_column(self, spark):
        from utilities import add_adi_info
        df = spark.createDataFrame([("a", "390490040001")], "id string, blockGroup string")
        result = add_adi_info(df, self._adi(spark))
        assert result.columns == ["id", "blockGroup", "adiNatRank", "adiNatRankGroup", "adiStaRank"]
        row = result.collect()[0]
        assert row["adiNatRank"] == 55 and row["adiNatRankGroup"] == 2 and row["adiStaRank"] == 6

    def test_column_and_prefix(self, spark):
        from utilities import add_adi_info
        df = spark.createDataFrame([("1", "390490040001", "x"), ("2", "551410113003", "y"), ("3", "999999999999", "z"),
                                    ("4", None, "w")], "ORGNPINM string, providerCensusBlockGroup string, other string")
        result = add_adi_info(df, self._adi(spark), blockGroupCol="providerCensusBlockGroup", prefix="provider")
        assert result.columns == ["ORGNPINM", "providerCensusBlockGroup", "other",
                                  "providerAdiNatRank", "providerAdiNatRankGroup", "providerAdiStaRank"]
        rows = {r["ORGNPINM"]: r for r in result.collect()}
        assert len(rows) == 4 and rows["1"]["providerAdiNatRank"] == 55
        assert rows["2"]["providerAdiNatRank"] is None
        assert rows["3"]["providerAdiStaRank"] is None and rows["4"]["providerAdiNatRankGroup"] is None


class TestCleanThroughDates:

    def _dataframes(self, spark):
        # each facility base: claim 1 clean, claim 2 through after death (day 105), claim 3 through < admission
        facility = lambda: spark.createDataFrame([(1, 1, 100, 105), (1, 2, 100, 106), (1, 3, 104, 103)],
                                                 "DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int")
        ip = spark.createDataFrame([(1, 1, 100, 105, 105), (1, 2, 100, 106, 105), (1, 3, 104, 103, 105)],
                                   "DSYSRTKY int, CLAIMNO int, ADMSN_DT_DAY int, THRU_DT_DAY int, DEATH_DT_DAY int")
        op = spark.createDataFrame([(1, 1, 106)], "DSYSRTKY int, CLAIMNO int, THRU_DT_DAY int")
        mbsf = spark.createDataFrame([(1, 2020, "V", 2020, 105, 20200414)],
                                     "DSYSRTKY int, RFRNC_YR int, V_DOD_SW string, DEATH_DT_YEAR int, "
                                     "DEATH_DT_DAY int, DEATH_DT long")
        return {"ipBase": ip, "opBase": op, "snfBase": facility(), "hhaBase": facility(), "hospBase": facility(),
                "mbsf": mbsf}

    def test_cleans_facility_claims_and_keeps_their_columns(self, spark):
        from cms.utilities import clean_through_dates
        dataframes = self._dataframes(spark)
        columns = {k: df.columns for k, df in dataframes.items()}
        cleaned = clean_through_dates(dataframes)
        for k in ("ipBase", "snfBase", "hhaBase", "hospBase"):
            assert [r["CLAIMNO"] for r in cleaned[k].collect()] == [1], k
            assert cleaned[k].columns == columns[k], k

    def test_leaves_op_untouched(self, spark):
        from cms.utilities import clean_through_dates
        assert clean_through_dates(self._dataframes(spark))["opBase"].count() == 1


class TestPrepMaPenetrationDF:

    def test_the_counties_of_states_01_to_09_get_their_leading_zero(self, spark):
        from utilities import prep_maPenetrationDF
        df = spark.createDataFrame([("1001", "45.67%", "2019"), ("06037", "52.10%", "2019"), ("39049", "40.00%", "2019")],
                                   ["FIPS", "Penetration", "Year"])
        rows = {r["FIPS"]: r["Penetration"] for r in prep_maPenetrationDF(df).collect()}
        assert rows == {"01001": 45, "06037": 52, "39049": 40}


def test_day_number_counts_as_the_through_date_does(spark):
    #get_dayNumber of a date equals the THRU_DT_DAY add_through_date_info gives it; a value that is no date, or of a year
    #outside daysInYearsPriorDict, is null
    from cms.utilities import add_through_date_info
    from utilities import daysInYearsPriorDict, get_dayNumber
    dates = [20190101, 20191231, 20200229, 20200301, 20210101]
    df = spark.createDataFrame([(d,) for d in dates], "THRU_DT int")
    out = add_through_date_info(df).select("THRU_DT_DAY", get_dayNumber("THRU_DT").alias("day")).collect()
    assert [r["day"] for r in out] == [r["THRU_DT_DAY"] for r in out]
    assert out[0]["day"] == daysInYearsPriorDict[2019] + 1 and out[2]["day"] + 1 == out[3]["day"]
    outside = max(daysInYearsPriorDict) + 1
    bad = spark.createDataFrame([(v,) for v in (20190230, 2019030, None, outside * 10000 + 101)], "REV_DT int")
    assert [r[0] for r in bad.select(get_dayNumber("REV_DT")).collect()] == [None] * 4
