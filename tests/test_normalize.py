"""
Tests for normalize.py's split_make_model — the re-splitting logic that
fixes up ingest.py's greedy make/model regex capture. No Spark needed.
"""

from normalize import split_make_model


def test_two_word_make_land_rover():
    # transform.py's own sample output has "Land Rover, Range, 1" in
    # model_ranking — this is that exact case.
    assert split_make_model("Land", "Rover Range Rover Sport") == ("Land Rover", "Range", "Rover Sport")


def test_two_word_make_mercedes_benz():
    assert split_make_model("Mercedes", "Benz S-Class 2020") == ("Mercedes Benz", "S-Class", "2020")


def test_single_word_make_with_model_and_trim():
    # the case called out in transform.py's docstring: "Toyota RAV4" comes
    # out of ingest.py as make="Toyota RAV", model_trim_raw="4 XLE".
    assert split_make_model("Toyota", "RAV 4 XLE") == ("Toyota", "RAV", "4 XLE")


def test_unknown_make_falls_back_to_ingest_split():
    # not in KNOWN_MAKES at all — trust the original loose split rather
    # than dropping the row.
    assert split_make_model("Zeekr", "001 Long Range") == ("Zeekr", "001", "Long Range")


def test_make_with_no_model():
    assert split_make_model("Toyota", "") == ("Toyota", "", "")


def test_single_token_model_no_trim():
    assert split_make_model("BMW", "7") == ("BMW", "7", "")


def test_none_inputs_dont_crash():
    assert split_make_model(None, None) == ("", "", "")
