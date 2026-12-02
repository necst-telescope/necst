# v3.8 expanded coverage / non-regression report

この文書は、v3.8 previous short で上位文書が短くなりすぎた問題を検出し、expanded complete で本文量を回復したことを記録する。

```json
{
  "v3_5_base": {
    "md_count": 16,
    "total_chars": 292648,
    "total_lines": 12091
  },
  "v3_8_previous_short": {
    "md_count": 14,
    "total_chars": 152258,
    "total_lines": 2229
  },
  "v3_8_expanded": {
    "md_count": 23,
    "total_chars": 408526,
    "total_lines": 17678
  }
}
```

## 判定

- v3.8 previous short は v3.5 base より大幅に短く、完全版として不十分。
- v3.8 expanded は v3.5 base の長文本文を保持し、v3.8 変更を統合した。
