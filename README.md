## アーキテクチャ
![manager-spy](docs/images/manager-spy.png)

## 処理フロー（全体）

関数登録要求（`/Manager/register`）を受信してから配置先ノードを決定するまでの3フェーズ：

```text
[ クライアント (Registerer) ]
       │  Interest: /Manager/register
       │  ApplicationParameters: { "code_ref": "/{client-router}/...", "preference": {...} }
       ▼
[ Manager ]
  ┌─────────────────────────────────────────────────────────────────────────┐
  │ フェーズ1: フィルタリング（環境変数 NODE_FILTER_POLICY で制御）           │
  │  'ALL'   : 全ノードを対象（デフォルト・後方互換）                         │
  │  'NLSR'  : クライアント側ルータの NLSR に Interest を送信し               │
  │            累積コスト（最短経路コスト）上位 M 台に絞り込む                │
  │  'RANDOM': ランダムに K 台をサンプリング                                  │
  │  'HYBRID': NLSR近傍フィルタ（上位 M 台）→ ランダムサンプリング（K 台）   │
  └────────────────────────────┬────────────────────────────────────────────┘
                               │ 候補ノード（K台）
  ┌────────────────────────────▼────────────────────────────────────────────┐
  │ フェーズ2: リソース収集                                                   │
  │  候補ノードの Spy に Interest を並行送信 → リソース Dataパケット受信       │
  └────────────────────────────┬────────────────────────────────────────────┘
                               │
  ┌────────────────────────────▼────────────────────────────────────────────┐
  │ フェーズ3: スコアリング・ノード選定（select_node）                         │
  │  3つの計算手法でスコアを算出、preference_score（手法1）で配置先を決定      │
  └────────────────────────────┬────────────────────────────────────────────┘
                               │
[ 選定ノードの Seed ] へ Pod作成指示
```

## 計算ロジック

参考文献に基づき、CPU等の計算リソースは **75〜80% を超えると処理能力の低下がみられる** ため、本システムでは **80% を安全上限（実効最大容量）** とみなし、80% を超えないようにスコアリング・配置判定を行います（環境変数 `SAFE_CAPACITY_LIMIT` で変更可能、デフォルト: `80.0`）。

### Spy

Spy は起動後、バックグラウンドタスクにおいて **0.5秒間隔で CPU・メモリ・帯域 の3つのリソースを並列サンプリング** し、**直近5秒間（10サンプル）の単純移動平均（SMA: Simple Moving Average）** を計算・保持します。
Manager からリソース収集リクエスト（`/{node}/spy/resource` Interest）を受け取った際は、待機時間なし（即答）でこの直近5秒平均のメトリクスを Data パケットとして返却します。また、返却した Data パケットの内容はログに出力されます。

#### 80%安全上限モデルによる実効空き割合の計算
使用率（%）が 80% 以上に達したノードは実質的な空き容量ゼロ（0.0）とし、0%〜80% の範囲を 1.0〜0.0 にスケールします。

```text
effective_free_ratio = max(0.0, (80.0 - usage_percent) / 80.0)
```

#### サンプリング設定（環境変数）

| 環境変数 | デフォルト | 説明 |
|---|---|---|
| `SPY_SAMPLE_INTERVAL` | `0.5` | リソースサンプリング間隔（秒） |
| `SPY_WINDOW_SECONDS` | `5.0` | 単純移動平均の窓長（秒） |
| `SPY_HEARTBEAT_INTERVAL` | `10.0` | ハートビートログ出力間隔（秒） |
| `SAFE_CAPACITY_LIMIT` | `80.0` | 実効安全上限（%） |

#### 取得メトリクス（総量はハードウェア固定値、使用量・空き量は直近5秒平均）
- **CPU**:
  - `total_cores`: 総論理コア数（`psutil.cpu_count(logical=True)`）
  - `used_cores`: 実効使用コア数（`(cpu_percent / 100) × total_cores`）
  - `free_cores`: 実効空きコア数（`total_cores - used_cores`）
  - `effective_free_cores`: 80%安全上限に基づく実効空きコア数（`max(0, total_cores × 0.8 - used_cores)`）
  - `cpu_free_ratio`: 実効空き割合（`effective_free_ratio(cpu_usage_percent)`）
  - `cpu_usage_ratio`: 使用割合（`used_cores / total_cores`）
- **メモリ**:
  - `total_bytes`: 総物理メモリ量（`psutil.virtual_memory().total`）
  - `used_bytes`: 使用メモリ量（`total_bytes - available`）
  - `free_bytes`: 利用可能メモリ量（`psutil.virtual_memory().available`）
  - `effective_free_bytes`: 80%安全上限に基づく実効空きメモリ量（`max(0, total_bytes × 0.8 - used_bytes)`）
  - `mem_free_ratio`: 実効空き割合（`effective_free_ratio(mem_usage_percent)`）
  - `mem_usage_ratio`: 使用割合（`used_bytes / total_bytes`）
- **帯域**:
  - `capacity_bps`: インターフェース最大容量（デフォルト 1 Gbps）
  - `used_bps`: 実効送受信帯域（`in_bps + out_bps`）
  - `free_bps`: 空き帯域（`capacity_bps - used_bps`）
  - `effective_free_bps`: 80%安全上限に基づく実効空き帯域（`max(0, capacity_bps × 0.8 - used_bps)`）
  - `bandwidth_free_ratio`: 実効空き割合（`effective_free_ratio(usage_percent)`）
  - `bandwidth_usage_ratio`: 使用割合（`used_bps / capacity_bps`）
- **メタデータ**:
  - `timestamp`: サンプリング・計算時刻のUNIXエポック秒（データの鮮度証明）
  - `sample_count`: 単純移動平均の計算に用いられたサンプル数（1〜10）

監視対象のインターフェースは環境変数 `NETWORK_INTERFACE` で変更できます（例: `NETWORK_INTERFACE=eth0`、未設定時は `ens18`）。

---

### Manager

Manager は関数の登録要求（`/Manager/register`）を受け取ると、各ノードの Spy から収集したメトリクスを基にノードの評価を行います。
評価および最適な配置アルゴリズム模索のため、以下の5つの計算手法が実装されており、環境変数 `SCORE_MODE`（デフォルト: `preference`）で配置決定に用いる手法を切り替えられます（ログには全手法のスコアが出力されます）。

#### 手法1: リソース優先度・配置後実効残余割合重視スコア（`score` / preference_score）
Kubernetes の `NodeResourcesFit`（`LeastAllocated`）の思想と 80% 安全上限モデルに基づき、現在の使用量に新規関数の要求リソース量（$\Delta$）を加算した **配置後の予測使用率割合（$f_r$）** から実効残余割合（0〜100点）を算出し、CPU・メモリ・帯域の優先度重み（`high`: 3、`medium`: 2、`low`: 1）で加重平均する。
配置後にいずれかのリソースが 80% 安全上限を超える場合（実効空き容量不足）は配置不可（`0` 点）となります。

```text
# 80%安全上限チェック (配置後超過する場合は 0 点):
if eff_free_cores < req_cores or eff_free_mem < req_mem or eff_free_bw < req_bw:
    return 0

# 配置後の予測使用率割合 (0.0〜1.0)
f_cpu = (total_cores - free_cores + req_cores) / total_cores
f_mem = (total_mem - free_mem + req_mem) / total_mem
f_bw  = (capacity_bps - free_bw + req_bw) / capacity_bps

# 配置後の実効残余割合 (80%上限を基準とした 0〜100点)
after_free_r = max(0, (0.8 - f_r) / 0.8 × 100)
score = (after_free_cpu × cpu_weight + after_free_mem × memory_weight + after_free_bw × bandwidth_weight) / (cpu_weight + memory_weight + bandwidth_weight)
```

#### 手法2: リソース均等化スコア（`balance_score` / BalancedResourceAllocation）
Kubernetes の `NodeResourcesBalancedAllocation` の思想に基づき、各ノードの**絶対的な空きコア数・空きメモリ量・空き帯域量**と、新規関数の `preference`（要求の高さ）から割り当てられる**絶対要求リソース量（$\Delta$）**を用いて、配置後の3リソース使用率比率が均等になるノードに高いスコアを与える計算式（最大100点）。

```text
# 想定要求リソース量 (Preferenceによる絶対値設定):
# CPU: high 1.0コア, medium 0.5コア, low 0.2コア
# メモリ: high 1GiB, medium 512MiB, low 256MiB
# 帯域: high 100Mbps, medium 50Mbps, low 20Mbps

# 80%安全上限チェック:
# 配置後の使用率が80%を超える場合 (実効空き容量 < 要求量) は性能低下領域に入るため 0 点
if eff_free_cores < req_cores or eff_free_mem < req_mem or eff_free_bw < req_bw:
    return 0

# 配置後の予測使用率割合 (0.0〜1.0)
f_cpu = (total_cores - free_cores + req_cores) / total_cores
f_mem = (total_mem - free_mem + req_mem) / total_mem
f_bw  = (capacity_bps - free_bw + req_bw) / capacity_bps

diff = (|f_cpu - f_mem| + |f_mem - f_bw| + |f_bw - f_cpu|) / 3
balance_score = max(0, 100 - diff × 100)
```

#### 手法3: 複合スコア（`combined_score`）
上記2つのスコア（`score` と `balance_score`）に重み付け（初期値 1:1）を行い、両者を統合したスコアを算出する。重みは環境変数 `SCORE_WEIGHT_PREFERENCE` および `SCORE_WEIGHT_BALANCE` で調整可能。

```text
combined_score = (weight_preference × score + weight_balance × balance_score) / (weight_preference + weight_balance)
```

#### 手法4: 均衡ペナルティ乗算スコア（`penalty_score`）
配置後残余割合の加重平均（`score`）を主スコアとし、配置後のノード内リソース偏差 `diff`（0.0〜1.0）に応じたペナルティ係数を乗算する単一統合モデル。ペナルティ率 `alpha`（0.0〜1.0）は環境変数 `PENALTY_ALPHA`（デフォルト: `0.5`）または関数引数 `penalty_alpha` で変更可能。

```text
penalty_score = max(0, score × (1.0 - alpha × diff))
```

#### 手法5: 加重幾何平均スコア（`geometric_score`）
CPU・メモリ・帯域の非代替性（AND条件・比例公平性モデル）に基づき、配置後の実効残余割合（`after_free_r`）を算術平均ではなく**加重幾何平均**で統合する単一スコア。いずれか1つのリソース残余が 0 に近づくとスコア全体が急激に低下するため、追加パラメータなしで特定リソースの立ち枯れを自然に回避できる。

```text
total_w = cpu_weight + memory_weight + bandwidth_weight
geometric_score = (after_free_cpu ^ (cpu_weight / total_w))
                × (after_free_mem ^ (memory_weight / total_w))
                × (after_free_bw  ^ (bandwidth_weight / total_w))
```

#### スコアリング設定（環境変数）

| 環境変数 | デフォルト | 説明 |
|---|---|---|
| `SCORE_MODE` | `preference` | 配置決定に使用する手法（`preference` / `balance` / `combined` / `penalty` / `geometric`） |
| `SCORE_WEIGHT_PREFERENCE` | `1.0` | `combined` 時の Preference 重み |
| `SCORE_WEIGHT_BALANCE` | `1.0` | `combined` 時の Balance 重み |
| `PENALTY_ALPHA` | `0.5` | `penalty` 時の均衡ペナルティ率（`0.0`〜`1.0`） |
| `SAFE_CAPACITY_LIMIT` | `80.0` | 配置時の実効安全上限（%） |

---

### フィルタリングフェーズ（NlsrClient）

Managerは関数登録要求を受け取ると、スコアリング・リソース収集の**前段**にフィルタリングフェーズを実施できます。

#### クライアント接続先ルータの特定

関数登録 Interest の `ApplicationParameters` 内に含まれる `code_ref`（例: `/{router_name}/registerer/functions/...`）の先頭コンポーネントから、クライアントが接続しているルータ名を取得します（`client_router` フィールドによる明示的な指定も可能）。

#### NLSR Status Dataset によるルーティングテーブル取得

```text
Interest: /ndn/k8s/%C1.Router/<client-router>/nlsr/routing-table
Data   : TLV形式のルーティングテーブル
         RouteTableEntry (type=145) × n:
           Name (type=7)       ... 宛先プレフィックス
           Nexthop (type=146):
             Cost (type=149)   ... 最短累積コスト (uint64)
```

- NLSRはダイクストラ法でLSDB（Link State Database）から計算した**最短累積コスト**を保持しており、1回のInterestで取得可能。
- 「クライアントのルータ」へ問い合わせることで、**クライアント視点の**ネットワーク距離を取得。

#### 環境変数による制御

| 環境変数 | デフォルト | 説明 |
|---|---|---|
| `NODE_FILTER_POLICY` | `ALL` | `ALL` / `NLSR` / `RANDOM` / `HYBRID` |
| `NLSR_TOP_M` | `10` | NLSRフィルタで残す低コスト上位ノード数（M台） |
| `SAMPLE_NODE_COUNT` | `5` | ランダムサンプリングで問い合わせるノード数（K台） |
| `NLSR_INTEREST_TIMEOUT_MS` | `3000` | NLSRへのInterestタイムアウト（ms） |
| `NLSR_ROUTER_PREFIX_FORMAT` | `/ndn/k8s/%%C1.Router/%s/nlsr/routing-table` | NLSRルータプレフィックスのフォーマット |

#### フォールバック動作

- NLSRからのData取得が失敗した場合は、Manager自身のルータのNLSRへフォールバック。
- さらに失敗した場合は、フィルタなし（全ノード対象）で動作を継続。

---

## Interest 仕様（ApplicationParameters 命名規則とフォーマット）

本システム間で送受信される Interest の `ApplicationParameters`（JSON）の命名規則およびデータ構造です。

### 1. クライアント（Registerer） → Manager (`/Manager/register`)

関数登録要求の Interest です。リソース要求は **抽象優先度（`preference`）** または **絶対値要求量（`demand`）** のどちらか一方、あるいは併用が可能です。

```json
{
  "name": "image-filter",
  "runtime": "python",
  "requirements": ["numpy", "Pillow"],
  "code_ref": "/ndn-router-0/registerer/functions/image-filter",
  "registerer_prefix": "/ndn-router-0/registerer/functions/image-filter/status",

  // 方式A: 抽象優先度指定 (ユーザーが詳細なリソース量を知らない場合)
  // "high" (重み3), "medium" (重み2), "low" (重み1)
  "preference": {
    "cpu": "high",
    "memory": "medium",
    "bandwidth": "low"
  },

  // 方式B: 絶対値要求量指定 (詳細に指定したい場合)
  // ※ demand のみ指定された場合、Manager が基準値から自動的に high/medium/low を逆算するため preference の併記は不要
  "demand": {
    "cpu": 0.8,             // CPUコア数 (float: 例 0.8 = 0.8コア)
    "memory": 1073741824,   // メモリ量 (int/float: Bytes単位, 例 1073741824 = 1 GiB)
    "bandwidth": 50000000   // 帯域幅 (int/float: bps単位, 例 50000000 = 50 Mbps)
  }
}
```

#### 環境変数による Registerer 側の指定（`function-utils/registerer`）
- 抽象優先度: `FUNCTION_PREFERENCE_CPU`, `FUNCTION_PREFERENCE_MEMORY`, `FUNCTION_PREFERENCE_BANDWIDTH` (`high` / `medium` / `low`)
- 絶対値要求量: `FUNCTION_DEMAND_CPU` (コア数), `FUNCTION_DEMAND_MEMORY` (Bytes), `FUNCTION_DEMAND_BANDWIDTH` (bps)

---

### 2. Manager → Seed (`/{node}/seed`)

選定ノード上の Seed デーモンに対して Function Pod 作成を指示する Interest です。
再配置機能との連携のため、Manager が配置選定に用いた **確定要求リソース量（`predicted_demand`）** が付与されます。

```json
{
  "type": "CREATE",
  "name": "image-filter",
  "runtime": "python",
  "requirements": ["numpy", "Pillow"],
  "code_ref": "/ndn-router-0/manager/functions/image-filter",
  "registerer_prefix": "/ndn-router-0/registerer/functions/image-filter/status",

  // Manager が配置計算に使用した予測リソース要求量 (絶対値)
  // 再配置機能の実装者は、Pod起動後の実測値とこの predicted_demand を比較して乖離を検知できる
  "predicted_demand": {
    "cpu": 0.8,
    "memory": 1073741824,
    "bandwidth": 50000000
  }
}
```


