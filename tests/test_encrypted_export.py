"""Exports that the Android app encrypted."""

from __future__ import annotations

import base64

import pytest

from green2blue.exceptions import InvalidZipError, PassphraseNeededError, WrongPassphraseError
from green2blue.parser.zip_reader import open_export_zip

# Written by libsodium itself, with chunks of 100 bytes.
FROM_LIBSODIUM = base64.b85decode(
    "Q&UAo0RI31000030000$Et!y>z*52q-{|~QpIfRD0001FvOpF}3>^l-"
    "vlW()b;Li;4QzxmUl9w))G#vA?l=q?;aH}fP$BNwEA&ija<ABEpdD9Bo`3om{sCBPe1`$IlP~fui4MxVr~`nNR;l"
    "&zPKL<(;$oVn)n-oOVcVg%roZt(7bhfFNPNQ4!!dt_?_&#DppZS-f9RpKY#rY&AZ&X6sFmEGD3R-"
    "m{{&lil7<wN&Wm3O0u&m<nG+`<i6<(oA2dInZav^o&*}X1k+7_$#Q6So)|ZdKRd4u%TP#m6fP@NC^?5lzQYseoxu"
    "s7mQ@CB8JhE<7n#`rQTwtz3RKk_xE0H}6$rENI9dAx#T$Mtw;I6C&O7+xT+kw=`hSWPa?VLiJ#K_+m9=}Z8lA**2"
    "Fh-"
    "%G)wkr0lyHJ*%W|y#^pGDKtJf3fo^y5vmzlbQbcO5jp0IAW+6JDMl}`2g37TQ}C*9xGNcQ`(9Ipu#?l+_x@VYeMR"
    "zVhaH-Dlx9SqrmCBXN0o$L|<|I$w{?%`ZcV>%N4du4=YHGJj<ibsC6xXCh%m;4H?L2C8"
)


@pytest.fixture
def export(tmp_path):
    path = tmp_path / "messages.zip.ssef"
    path.write_bytes(FROM_LIBSODIUM)
    return path


def test_what_libsodium_encrypted_is_read(export):
    with open_export_zip(export, " correct horse ") as opened:
        assert '"body": "secret"' in next(opened.lines())
        picture = opened.find_media("/data/app_parts/PART_1.jpg")
        assert opened.open_media(picture).read() == b"picture " * 4


def test_a_missing_and_a_wrong_passphrase_are_told_apart(export):
    with pytest.raises(PassphraseNeededError), open_export_zip(export):
        pass
    with pytest.raises(WrongPassphraseError), open_export_zip(export, "wrong"):
        pass


@pytest.mark.parametrize("end", [-50, 60 + 2 * 117, 40], ids=["cut", "cut-at-a-chunk", "header"])
def test_a_file_that_was_not_copied_whole_says_so(export, end):
    export.write_bytes(FROM_LIBSODIUM[:end])
    with (
        pytest.raises(InvalidZipError, match="incomplete"),
        open_export_zip(export, "correct horse"),
    ):
        pass
