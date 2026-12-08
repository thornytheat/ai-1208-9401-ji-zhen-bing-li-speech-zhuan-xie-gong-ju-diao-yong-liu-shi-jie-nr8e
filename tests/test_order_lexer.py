from __future__ import annotations

import unittest

from triage_order_stream.order_lexer import (
    IncrementalOrderLexer,
    LexErrorCode,
    LexTokenKind,
    LexerConfig,
)


def _coalesce_tokens(tokens: list) -> list[tuple]:
    out: list[tuple] = []
    for tok in tokens:
        if tok.kind == LexTokenKind.TEXT:
            if out and out[-1][0] == LexTokenKind.TEXT:
                out[-1] = (LexTokenKind.TEXT, out[-1][1] + tok.text)
            else:
                out.append((LexTokenKind.TEXT, tok.text))
        elif tok.kind == LexTokenKind.LEX_ERROR:
            out.append((tok.kind, tok.error_code))
        else:
            out.append((tok.kind, tok.tag_name, tok.attrs))
    return out


class TestOrderLexer(unittest.TestCase):
    def test_one_char_cut_equals_whole_string_with_tags_and_attrs(self) -> None:
        src = (
            '患者血钾<3.0 mmol/L，'
            '<clinical_tool name="medication_order" order_id="ord-1" note="dose &gt; 0 \\"stat\\"">'
            '{"drug":"氯化钾","dose":15}</clinical_tool>'
            '<dose_alert drug="potassium_chloride" severity="warn" message="infusion >= 1h" />'
        )
        whole_lex = IncrementalOrderLexer()
        whole_toks = whole_lex.feed(src, is_eof=True)

        char_lex = IncrementalOrderLexer()
        char_toks = []
        for idx, ch in enumerate(src):
            char_toks.extend(char_lex.feed(ch, is_eof=(idx == len(src) - 1)))

        self.assertEqual(_coalesce_tokens(char_toks), _coalesce_tokens(whole_toks))
        open_tags = [t for t in char_toks if t.kind == LexTokenKind.OPEN_TAG]
        self.assertEqual(len(open_tags), 1)
        self.assertEqual(open_tags[0].attrs["note"], 'dose > 0 "stat"')

    def test_gt_and_slash_gt_inside_quoted_attribute_do_not_close_tag(self) -> None:
        src = '<dose_alert drug="insulin" message="if BG > 15 /> adjust" severity="info" />'
        lex = IncrementalOrderLexer()
        toks = []
        for idx, ch in enumerate(src):
            toks.extend(lex.feed(ch, is_eof=(idx == len(src) - 1)))
        self.assertEqual(len(toks), 1)
        self.assertEqual(toks[0].kind, LexTokenKind.SELF_CLOSING_TAG)
        self.assertEqual(toks[0].attrs["message"], "if BG > 15 /> adjust")

    def test_escaped_entity_in_prose_never_triggers_tag(self) -> None:
        src = '医生口述 &lt;clinical_tool name="fake"&gt; 为普通文本 &amp; 完毕'
        lex = IncrementalOrderLexer()
        toks = lex.feed(src, is_eof=True)
        self.assertTrue(all(t.kind == LexTokenKind.TEXT for t in toks))
        merged = "".join(t.text for t in toks)
        self.assertEqual(merged, '医生口述 <clinical_tool name="fake"> 为普通文本 & 完毕')

    def test_unquoted_attribute_and_resync_to_next_valid_tag(self) -> None:
        src = '<clinical_tool name=unquoted>bad</clinical_tool><dose_alert drug="epi" severity="info"/>'
        lex = IncrementalOrderLexer()
        toks = lex.feed(src, is_eof=True)
        errors = [t for t in toks if t.kind == LexTokenKind.LEX_ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, LexErrorCode.ERR_LEX_UNQUOTED_ATTR)
        alerts = [t for t in toks if t.kind == LexTokenKind.SELF_CLOSING_TAG]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].tag_name, "dose_alert")

    def test_tag_buffer_overflow_and_attr_limit_enforced(self) -> None:
        lex = IncrementalOrderLexer(LexerConfig(max_tag_buffer_chars=64, max_attr_count=2))
        overflow_src = '<clinical_tool name="' + ("a" * 80) + '">x</clinical_tool>'
        toks = lex.feed(overflow_src, is_eof=True)
        self.assertTrue(
            any(t.error_code == LexErrorCode.ERR_LEX_BUFFER_OVERFLOW for t in toks)
        )

        lex2 = IncrementalOrderLexer(LexerConfig(max_tag_buffer_chars=256, max_attr_count=2))
        attr_src = '<dose_alert a="1" b="2" c="3" />'
        toks2 = lex2.feed(attr_src, is_eof=True)
        self.assertTrue(
            any(t.error_code == LexErrorCode.ERR_LEX_ATTR_LIMIT for t in toks2)
        )

    def test_truncated_tag_at_eof_emits_lex_error(self) -> None:
        lex = IncrementalOrderLexer()
        toks = lex.feed('<clinical_tool name="medication_order"', is_eof=True)
        self.assertEqual(len(toks), 1)
        self.assertEqual(toks[0].kind, LexTokenKind.LEX_ERROR)
        self.assertEqual(toks[0].error_code, LexErrorCode.ERR_LEX_TRUNCATED_TAG)


if __name__ == "__main__":
    unittest.main()
