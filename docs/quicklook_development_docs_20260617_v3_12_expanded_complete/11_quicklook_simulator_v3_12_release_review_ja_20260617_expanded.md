
# Quicklook Simulator v3.12 release review（2026-06-17）

## 結論

v3.12 は、v3.11をベースに `pause on product click` の実装不具合を修正した最新版である。v3.10 の staged update は採用せず、v3.9型のcache方針と v3.8以降のreplay実動作修正を維持する。

## 修正した不具合

v3.11では、`pause on product click` チェックボックスの状態にかかわらず、product selection でreplayが停止していた。原因は二つある。

1. `selectProduct()` の内部で常に `pauseReplay()` を呼んでいた。
2. `productSelect` が一般controlのpointer/focus pause対象に含まれていた。

v3.12では、product selection系の操作を一般controlから分離し、チェックボックスの状態を実際に参照するようにした。

## v3.12の正しい挙動

| 操作 | checkbox ON | checkbox OFF |
|---|---|---|
| product dropdown | pauseする | pauseしない |
| thumbnail click | pauseする | pauseしない |
| Product status row | pauseする | pauseしない |
| scenario変更 | pauseする | pauseする |
| TP scale変更 | pauseする | pauseする |
| time slider操作 | pauseする | pauseする |

## 検証

v3.12 sourceには `run_product_pause_option_checks.js` を追加した。この検証では、unchecked時に product selection が replay を止めないこと、checked時に停止すること、その他controlは従来通り停止することを確認する。

`validation_report_v3_12_summary.json` には以下が記録されている。

```json
{
  "version": "v3.12",
  "fix": "pause on product click checkbox now controls product selection pause behavior",
  "base": "v3.11 stable rollback from v3.10 staged update",
  "verified": {
    "node_check_app_js": "OK",
    "run_all_checks_sh": "OK",
    "run_product_pause_option_checks_js": "OK",
    "run_performance_checks_v39_js": "OK"
  }
}
```

## 採用しない方針

v3.10の staged all-product update は採用しない。理由は、長時間観測後半で全product thumbnails/statusが実用的な速度で揃わず、観測者が全体QCを判断しにくくなるためである。

## 次の実装への注意

- product selection はViewer stateであり、Producerやrecord processingを止めない。
- Viewer preferenceはrecord TOMLへ入れない。
- long観測の重さは、Producer precomputeまたはWorker化で解く。
