import asyncio
import json
import logging
import os
import random
import time
from pathlib import Path

from kubernetes import client, config
from ndn.encoding import Name
from ndn.types import InterestNack, InterestTimeout
from segmented_node_wrapper import SegmentedNodeWrapper

from ndn_routing import create_app
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from tracing import setup_tracing

LOG = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)
SEED_CODE_PREFIX = '/manager/functions'
CODE_FETCH_RETRY_TIMEOUT = 90

# ----------------------------------------------------------------
# フィルタリング設定（環境変数で切り替え可能）
# ----------------------------------------------------------------
# NODE_FILTER_POLICY: 'ALL'=全ノード対象 (デフォルト/後方互換),
#                     'NLSR'=NLSRコスト近傍フィルタのみ,
#                     'RANDOM'=ランダムサンプリングのみ,
#                     'HYBRID'=NLSRコスト近傍 + ランダムサンプリング (推奨)
NODE_FILTER_POLICY = os.getenv('NODE_FILTER_POLICY', 'ALL')
# NLSR近傍フィルタで残す上位ノード数 (低コスト上位M台)
NLSR_TOP_M = int(os.getenv('NLSR_TOP_M', '10'))
# ランダムサンプリングで最終的に問い合わせるノード数 (K台)
SAMPLE_K = int(os.getenv('SAMPLE_NODE_COUNT', '5'))
# NLSR Status DatasetのInterestタイムアウト (ms)
NLSR_INTEREST_TIMEOUT = int(os.getenv('NLSR_INTEREST_TIMEOUT_MS', '3000'))
# NLSR ルータプレフィックスのフォーマット (%s にルータ名が入る)
# 例: /ndn/k8s/%C1.Router/ndn-router-0/nlsr/routing-table
NLSR_ROUTER_PREFIX_FORMAT = os.getenv('NLSR_ROUTER_PREFIX_FORMAT',
                                       '/ndn/k8s/%%C1.Router/%s/nlsr/routing-table')
# NLSRルーティングテーブルのTLV type番号 (NLSR仕様に基づく)
NLSR_RT_STATUS_TLV  = 145  # RouteTableEntry TLV type
NLSR_NEXTHOP_TLV    = 146  # Nexthop TLV type
NLSR_COST_TLV       = 149  # Cost TLV type


def router_code_prefix():
    path = os.getenv('NFD_NAME_PATH', '/etc/ndn-config/ROUTER_NAME')
    router_name = Path(path).read_text(encoding='utf-8').strip()
    return router_name


def parse_nlsr_routing_table(raw_bytes):
    """NLSR Status Dataset (TLV) を簡易パースして宛先名→最小コストの辞書を返す。

    NLSRルーティングテーブルのTLV構造（NLSR仕様より）:
      RoutingTableStatus := RT-STATUS-TYPE TLV-LENGTH RouteTableEntry*
      RouteTableEntry    := ROUTE-TABLE-ENTRY-TYPE TLV-LENGTH Name Nexthop*
      Nexthop            := NEXTHOP-TYPE TLV-LENGTH Cost ...
      Cost               := COST-TYPE TLV-LENGTH uint64

    TLV type番号 (nlsr/tlv-nlsr.hpp):
      RouteTableEntry = 145
      Nexthop         = 146
      Cost            = 149
      Name            = 7 (ndn-cxx 標準)

    戻り値: {宛先名プレフィックス(str): 最小累積コスト(float)} の辞書
    """
    NDN_NAME_TLV  = 7
    RT_ENTRY_TLV  = NLSR_RT_STATUS_TLV   # 145
    NEXTHOP_TLV   = NLSR_NEXTHOP_TLV     # 146
    COST_TLV      = NLSR_COST_TLV        # 149

    def read_varint(data, pos):
        """NDN TLV の可変長 Type/Length を読む。戻り値: (値, 次のpos)"""
        b = data[pos]
        if b < 0xFD:
            return b, pos + 1
        elif b == 0xFD:
            val = int.from_bytes(data[pos + 1:pos + 3], 'big')
            return val, pos + 3
        elif b == 0xFE:
            val = int.from_bytes(data[pos + 1:pos + 5], 'big')
            return val, pos + 5
        else:
            val = int.from_bytes(data[pos + 1:pos + 9], 'big')
            return val, pos + 9

    def read_tlv(data, pos):
        """TLV ブロックを1つ読んで (type, value_bytes, 次のpos) を返す。"""
        if pos >= len(data):
            return None, None, pos
        t, pos = read_varint(data, pos)
        l, pos = read_varint(data, pos)
        v = data[pos: pos + l]
        return t, bytes(v), pos + l

    def decode_name(value_bytes):
        """Name TLV の value 部分を '/component1/component2' 形式のstrに変換する。"""
        GENERIC_NAME_COMPONENT = 8
        pos = 0
        parts = []
        while pos < len(value_bytes):
            t, v, pos = read_tlv(value_bytes, pos)
            if t is None:
                break
            if t == GENERIC_NAME_COMPONENT:
                try:
                    parts.append(v.decode('utf-8'))
                except UnicodeDecodeError:
                    parts.append(v.hex())
        return '/' + '/'.join(parts) if parts else '/'

    routing_table = {}  # {宛先名: 最小コスト}
    data = bytes(raw_bytes)
    pos = 0

    # トップレベルのTLVを読み進める（RoutingTableStatus全体）
    while pos < len(data):
        t, v, pos = read_tlv(data, pos)
        if t is None:
            break
        if t != RT_ENTRY_TLV:
            continue

        # RouteTableEntry の内側をパース: Name + Nexthop*
        inner_pos = 0
        dest_name = None
        min_cost = float('inf')

        while inner_pos < len(v):
            inner_t, inner_v, inner_pos = read_tlv(v, inner_pos)
            if inner_t is None:
                break

            if inner_t == NDN_NAME_TLV:
                dest_name = decode_name(inner_v)

            elif inner_t == NEXTHOP_TLV:
                # Nexthop 内の Cost TLV を探す
                nh_pos = 0
                while nh_pos < len(inner_v):
                    nh_t, nh_v, nh_pos = read_tlv(inner_v, nh_pos)
                    if nh_t is None:
                        break
                    if nh_t == COST_TLV and nh_v:
                        # Costはuint64のビッグエンディアン整数
                        cost = int.from_bytes(nh_v, 'big')
                        if cost < min_cost:
                            min_cost = cost

        if dest_name is not None and min_cost != float('inf'):
            routing_table[dest_name] = min_cost

    return routing_table


def extract_router_name_from_code_ref(request):
    """関数登録リクエストからクライアント接続先のルータ名を取得する。

    優先順位:
    1. request['client_router']: 明示的に指定された場合
    2. request['code_ref']: '/{router_name}/registerer/...' の形式からパース
    3. 取得不可の場合は None を返す（Managerのルータへフォールバック）
    """
    # 明示的な client_router フィールドが最優先
    client_router = request.get('client_router')
    if isinstance(client_router, str) and client_router.strip():
        return client_router.strip().lstrip('/')

    # code_ref から先頭コンポーネントを抽出
    # 例: "/ndn-router-0/registerer/functions/average" → "ndn-router-0"
    code_ref = request.get('code_ref', '')
    if isinstance(code_ref, str) and code_ref.strip():
        parts = code_ref.strip().lstrip('/').split('/')
        if parts and parts[0]:
            return parts[0]

    return None


def filter_candidate_nodes(node_names, routing_table, policy=None, top_m=None, sample_k=None):
    """NLSRルーティングテーブルを使ってノードリストをフィルタリング・サンプリングする。

    Args:
        node_names: K8s ワーカーノード名のリスト (例: ['kube1', 'kube2', ...])
        routing_table: parse_nlsr_routing_table() で得た {宛先名: コスト} の辞書
        policy: フィルタリングポリシー ('ALL', 'NLSR', 'RANDOM', 'HYBRID')
        top_m: NLSRフィルタで残す上位M台
        sample_k: 最終的にサンプリングするK台

    Returns:
        フィルタリング後のノード名リスト

    NLSRルーティングテーブルでのノード名マッチング:
        NLSR が保持する宛先名はルータプレフィックス (例: '/ndn-router-0')。
        本研究環境では nlsr.conf の `advertising { prefix /@ROUTER@ }` により
        ルータ名がそのまま名前空間上の宛先プレフィックスとなる。
        K8sノード名 (例: 'kube1') と NLSR 上のルータ名は必ずしも一致しないため、
        ノード名に含まれる文字列で部分マッチを行うフォールバックも備える。
    """
    _policy = policy or NODE_FILTER_POLICY
    _top_m = top_m or NLSR_TOP_M
    _sample_k = sample_k or SAMPLE_K

    # ALLは従来通り全ノードを対象とする
    if _policy == 'ALL':
        return list(node_names)

    # ---- NLSR近傍フィルタリング ----
    if _policy in ('NLSR', 'HYBRID'):
        # NLSRルーティングテーブルの各エントリのキー (宛先名) を使って
        # K8sのノード名とのマッチングを試みる
        # マッチング戦略:
        #   1. 宛先名にノード名が部分文字列として含まれる場合に対応付け
        #   2. 対応付けできなかったノードはコスト無限大として末尾に並べる
        node_costs = []
        for node in node_names:
            matched_cost = float('inf')
            for dest_name, cost in routing_table.items():
                # ルータ名 (例 'ndn-router-0') が宛先名に含まれるか、
                # またはノード名 (例 'kube1') が宛先名に含まれるか
                if node in dest_name or any(part in node for part in dest_name.strip('/').split('/')):
                    if cost < matched_cost:
                        matched_cost = cost
            node_costs.append((node, matched_cost))

        # コスト昇順でソートし上位M台を抽出
        node_costs.sort(key=lambda x: x[1])
        if len(node_costs) > _top_m:
            node_costs = node_costs[:_top_m]
            LOG.info('NLSR filter: top-%d nodes selected (out of %d)', _top_m, len(node_names))
        candidates = [n for n, _ in node_costs]
        LOG.info('NLSR filter result: %s', candidates)
    else:
        candidates = list(node_names)

    # ---- ランダムサンプリング ----
    if _policy in ('RANDOM', 'HYBRID'):
        if len(candidates) > _sample_k:
            candidates = random.sample(candidates, _sample_k)
            LOG.info('Random sampling: %d nodes sampled from %d candidates', _sample_k, len(candidates))

    return candidates


def normalize_preference(preference):
    # 戻り値の例: {'cpu': 'high', 'memory': 'medium', 'bandwidth': 'low'}
    # 省略項目はmediumで補完し、不正なキー・値はValueErrorに
    if not isinstance(preference, dict) or set(preference) - {'cpu', 'memory', 'bandwidth'}:
        raise ValueError('preference must be an object containing only cpu, memory, and bandwidth')
    result = {key: preference.get(key, 'medium') for key in ('cpu', 'memory', 'bandwidth')}
    for key, value in result.items():
        if not isinstance(value, str) or value not in ('high', 'medium', 'low'):
            raise ValueError(f'preference.{key} must be high, medium, or low')
    return result


def infer_preference_level(val, low_val, med_val, high_val):
    """絶対値の要求リソース量から high / medium / low を自動判定する。
    中間値(lowとmedの中間、medとhighの中間)をしきい値としてマッピング。
    """
    th_low_med = (low_val + med_val) / 2.0
    th_med_high = (med_val + high_val) / 2.0
    if val <= th_low_med:
        return 'low'
    elif val <= th_med_high:
        return 'medium'
    else:
        return 'high'


def resolve_resource_requirements(request):
    """リクエストから preference (優先度) と demand (確定要求リソース量) を解決する。

    1. demand (絶対値: cpuコア数, memoryバイト数, bandwidth bps) が指定されている場合:
       - ユーザーが絶対値のみを指定した場合でも二重入力を防ぐため、Manager側で
         その絶対値が high/medium/low のどれに相当するかを自動判定して preference を決定する。
       - preference が明示的に併記されている場合は、ユーザー指定の優先度を尊重する。
    2. demand が指定されていない場合 (従来通り):
       - preference (high/medium/low) から PREFERENCE_DEMAND を引いて確定要求リソース量を算出。

    戻り値: (preference: dict, demand: dict)
    """
    raw_demand = request.get('demand')
    raw_pref = request.get('preference')

    resolved_demand = {}
    resolved_pref = {}

    if isinstance(raw_demand, dict) and any(k in raw_demand for k in ('cpu', 'memory', 'bandwidth')):
        for key in ('cpu', 'memory', 'bandwidth'):
            low_v = PREFERENCE_DEMAND[key]['low']
            med_v = PREFERENCE_DEMAND[key]['medium']
            high_v = PREFERENCE_DEMAND[key]['high']

            if key in raw_demand:
                val = float(raw_demand[key])
                resolved_demand[key] = max(0.0, val)
                if isinstance(raw_pref, dict) and raw_pref.get(key) in ('high', 'medium', 'low'):
                    resolved_pref[key] = raw_pref[key]
                else:
                    resolved_pref[key] = infer_preference_level(val, low_v, med_v, high_v)
            else:
                pref_val = raw_pref.get(key, 'medium') if isinstance(raw_pref, dict) else 'medium'
                if pref_val not in ('high', 'medium', 'low'):
                    pref_val = 'medium'
                resolved_pref[key] = pref_val
                resolved_demand[key] = PREFERENCE_DEMAND[key][pref_val]
    else:
        resolved_pref = normalize_preference(raw_pref if isinstance(raw_pref, dict) else {})
        for key in ('cpu', 'memory', 'bandwidth'):
            resolved_demand[key] = PREFERENCE_DEMAND[key][resolved_pref[key]]

    return resolved_pref, resolved_demand


DEFAULT_WEIGHT_PREFERENCE = float(os.getenv('SCORE_WEIGHT_PREFERENCE', '1.0'))
DEFAULT_WEIGHT_BALANCE = float(os.getenv('SCORE_WEIGHT_BALANCE', '1.0'))
DEFAULT_PENALTY_ALPHA = float(os.getenv('PENALTY_ALPHA', '0.5'))
SCORE_MODE = os.getenv('SCORE_MODE', 'preference').lower()

# 参考文献に基づき、CPU等のリソースは75〜80%を超えると処理能力の低下がみられるため、
# 80%を安全上限(実効最大容量)として空き容量・割合を評価する
SAFE_CAPACITY_LIMIT = float(os.getenv('SAFE_CAPACITY_LIMIT', '80.0'))

# 新規関数のPreferenceに応じた想定要求リソース量 (絶対値)
# CPU (コア数), メモリ (Bytes), 帯域 (bps)
PREFERENCE_DEMAND = {
    'cpu': {
        'high': float(os.getenv('DEMAND_CPU_HIGH', '1.0')),       # 1.0 コア
        'medium': float(os.getenv('DEMAND_CPU_MEDIUM', '0.5')),   # 0.5 コア
        'low': float(os.getenv('DEMAND_CPU_LOW', '0.2')),         # 0.2 コア
    },
    'memory': {
        'high': float(os.getenv('DEMAND_MEM_HIGH', str(1024 * 1024 * 1024))),     # 1 GiB
        'medium': float(os.getenv('DEMAND_MEM_MEDIUM', str(512 * 1024 * 1024))), # 512 MiB
        'low': float(os.getenv('DEMAND_MEM_LOW', str(256 * 1024 * 1024))),       # 256 MiB
    },
    'bandwidth': {
        'high': float(os.getenv('DEMAND_BW_HIGH', '100000000')),    # 100 Mbps
        'medium': float(os.getenv('DEMAND_BW_MEDIUM', '50000000')), # 50 Mbps
        'low': float(os.getenv('DEMAND_BW_LOW', '20000000')),       # 20 Mbps
    },
}


def select_node(resources, preference, demand=None, weight_preference=DEFAULT_WEIGHT_PREFERENCE, weight_balance=DEFAULT_WEIGHT_BALANCE, score_mode=None, penalty_alpha=DEFAULT_PENALTY_ALPHA):
    weights = {'high': 3, 'medium': 2, 'low': 1}
    cpu_weight = weights[preference['cpu']]
    memory_weight = weights[preference['memory']]
    bandwidth_weight = weights[preference['bandwidth']]

    def _extract_metrics_and_check_capacity(node):
        """ノードの総量・空き量・配置後予測使用率を算出し、80%安全上限チェックを行う"""
        cpu_obj = node.get('cpu', {})
        mem_obj = node.get('memory', {})
        bw_obj = node.get('bandwidth', {})

        free_cores = float(cpu_obj.get('free_cores', node.get('free_cores', 0.0)))
        total_cores = float(cpu_obj.get('total_cores', node.get('total_cores', 1.0))) or 1.0

        free_mem = float(mem_obj.get('free_bytes', node.get('free_bytes', 0.0)))
        total_mem = float(mem_obj.get('total_bytes', node.get('total_bytes', 1.0))) or 1.0

        free_bw = float(bw_obj.get('free_bps', node.get('free_bps', 0.0)))
        total_bw = float(bw_obj.get('capacity_bps', node.get('capacity_bps', 1_000_000_000.0))) or 1_000_000_000.0

        # フォールバック処理 (絶対値オブジェクトが存在しない古いDataパケット用)
        if free_cores == 0.0 and 'cpu_score' in node:
            usage = max(0.0, SAFE_CAPACITY_LIMIT - (float(node['cpu_score']) * (SAFE_CAPACITY_LIMIT / 100.0))) / 100.0
            total_cores = 4.0
            free_cores = total_cores * (1.0 - usage)
        if free_mem == 0.0 and 'mem_score' in node:
            usage = max(0.0, SAFE_CAPACITY_LIMIT - (float(node['mem_score']) * (SAFE_CAPACITY_LIMIT / 100.0))) / 100.0
            total_mem = 8.0 * 1024 * 1024 * 1024
            free_mem = total_mem * (1.0 - usage)
        if free_bw == 0.0 and 'bandwidth_score' in node:
            usage = max(0.0, SAFE_CAPACITY_LIMIT - (float(node['bandwidth_score']) * (SAFE_CAPACITY_LIMIT / 100.0))) / 100.0
            total_bw = 1_000_000_000.0
            free_bw = total_bw * (1.0 - usage)

        if demand and isinstance(demand, dict):
            req_cores = float(demand.get('cpu', PREFERENCE_DEMAND['cpu'][preference['cpu']]))
            req_mem = float(demand.get('memory', PREFERENCE_DEMAND['memory'][preference['memory']]))
            req_bw = float(demand.get('bandwidth', PREFERENCE_DEMAND['bandwidth'][preference['bandwidth']]))
        else:
            req_cores = PREFERENCE_DEMAND['cpu'][preference['cpu']]
            req_mem = PREFERENCE_DEMAND['memory'][preference['memory']]
            req_bw = PREFERENCE_DEMAND['bandwidth'][preference['bandwidth']]

        # 80%安全上限での実効空き容量チェック:
        # 配置によって使用率が80%を超える場合 (実効空き量 < 要求量)、性能低下を招くため配置不可 (is_safe=False)
        limit_ratio = SAFE_CAPACITY_LIMIT / 100.0
        eff_free_cores = max(0.0, total_cores * limit_ratio - (total_cores - free_cores))
        eff_free_mem = max(0.0, total_mem * limit_ratio - (total_mem - free_mem))
        eff_free_bw = max(0.0, total_bw * limit_ratio - (total_bw - free_bw))

        is_safe = not (eff_free_cores < req_cores or eff_free_mem < req_mem or eff_free_bw < req_bw)

        # 配置後の各リソース予測使用率割合 (0.0〜1.0)
        f_cpu = min(1.0, max(0.0, (total_cores - free_cores + req_cores) / total_cores))
        f_mem = min(1.0, max(0.0, (total_mem - free_mem + req_mem) / total_mem))
        f_bw = min(1.0, max(0.0, (total_bw - free_bw + req_bw) / total_bw))

        return is_safe, f_cpu, f_mem, f_bw

    # 1. リソース優先度(preference)と配置後の予測実効残余割合に基づくスコア (preference_score)
    #    Kubernetes の NodeResourcesFit (LeastAllocated) と同様、現在の使用量に新規関数の要求量を
    #    加算した「配置後の予測使用率」を用い、80%安全上限に対する実効残余割合(0〜100点)を加重平均する。
    #    配置後にいずれかのリソースが80%安全上限を超える場合は配置不可(0点)とする。
    def score(node):
        is_safe, f_cpu, f_mem, f_bw = _extract_metrics_and_check_capacity(node)
        if not is_safe:
            return 0.0
        limit_ratio = SAFE_CAPACITY_LIMIT / 100.0
        cpu_after_free = max(0.0, (limit_ratio - f_cpu) / limit_ratio * 100.0)
        mem_after_free = max(0.0, (limit_ratio - f_mem) / limit_ratio * 100.0)
        bw_after_free = max(0.0, (limit_ratio - f_bw) / limit_ratio * 100.0)
        return (cpu_weight * cpu_after_free + memory_weight * mem_after_free + bandwidth_weight * bw_after_free) / (cpu_weight + memory_weight + bandwidth_weight)

    # 2. BalancedResourceAllocationに基づく均等化スコア:
    #    各ノードの絶対的な空きコア数・空きメモリ量・空き帯域量を取得し、
    #    新規関数の要求リソース量(Preferenceまたはdemandによる絶対値)を配置した後の
    #    各リソースの使用率割合(fraction)が最も均等になるノードに高いスコアを与える。
    #    なお、配置後の使用率が80%安全上限を超える場合は性能劣化領域に入るため0点とする。
    def balance_score(node):
        is_safe, f_cpu, f_mem, f_bw = _extract_metrics_and_check_capacity(node)
        if not is_safe:
            return 0.0
        # 3リソース(CPU, メモリ, 帯域)のペア間差の平均 (差が小さいほど均等)
        diff = (abs(f_cpu - f_mem) + abs(f_mem - f_bw) + abs(f_bw - f_cpu)) / 3.0
        # 差が小さいほど高得点 (最大100点)
        return max(0.0, 100.0 - diff * 100.0)

    # 3. 2つのscore関数に重みづけ(初期値1対1)でこの2つのscoreを考慮した総合スコア
    def combined_score(node):
        total_weight = weight_preference + weight_balance
        if total_weight == 0:
            return 0.0
        return (weight_preference * score(node) + weight_balance * balance_score(node)) / total_weight

    # 4. 均衡ペナルティ乗算スコア (Penalty-Weighted Preference):
    #    配置後残余割合の加重平均 (preference_score) を主スコアとし、
    #    配置後のリソース偏差 diff に応じたペナルティ係数 (1 - alpha * diff) を乗算する。
    #    ペナルティ率 alpha (0.0〜1.0) は引数 penalty_alpha または環境変数 PENALTY_ALPHA で変更可能。
    def penalty_score(node):
        is_safe, f_cpu, f_mem, f_bw = _extract_metrics_and_check_capacity(node)
        if not is_safe:
            return 0.0
        limit_ratio = SAFE_CAPACITY_LIMIT / 100.0
        cpu_after_free = max(0.0, (limit_ratio - f_cpu) / limit_ratio * 100.0)
        mem_after_free = max(0.0, (limit_ratio - f_mem) / limit_ratio * 100.0)
        bw_after_free = max(0.0, (limit_ratio - f_bw) / limit_ratio * 100.0)
        pref = (cpu_weight * cpu_after_free + memory_weight * mem_after_free + bandwidth_weight * bw_after_free) / (cpu_weight + memory_weight + bandwidth_weight)
        diff = (abs(f_cpu - f_mem) + abs(f_mem - f_bw) + abs(f_bw - f_cpu)) / 3.0
        alpha = max(0.0, min(1.0, float(penalty_alpha)))
        return max(0.0, pref * (1.0 - alpha * diff))

    # 5. 加重幾何平均スコア (Weighted Geometric Mean / Proportional Fairness):
    #    CPU・メモリ・帯域の非代替性(AND条件)に基づき、算術平均ではなく加重幾何平均で評価する。
    #    いずれかのリソース残余が 0 に近づくとスコア全体が大きく低下し、立ち枯れを自然に回避する。
    def geometric_score(node):
        is_safe, f_cpu, f_mem, f_bw = _extract_metrics_and_check_capacity(node)
        if not is_safe:
            return 0.0
        limit_ratio = SAFE_CAPACITY_LIMIT / 100.0
        cpu_after_free = max(0.0, (limit_ratio - f_cpu) / limit_ratio * 100.0)
        mem_after_free = max(0.0, (limit_ratio - f_mem) / limit_ratio * 100.0)
        bw_after_free = max(0.0, (limit_ratio - f_bw) / limit_ratio * 100.0)
        total_w = cpu_weight + memory_weight + bandwidth_weight
        if total_w <= 0:
            return 0.0
        return (
            (cpu_after_free ** (cpu_weight / total_w))
            * (mem_after_free ** (memory_weight / total_w))
            * (bw_after_free ** (bandwidth_weight / total_w))
        )

    # ノード選択: score_mode ('preference' / 'balance' / 'combined' / 'penalty' / 'geometric') に応じて切り替え
    mode = (score_mode or SCORE_MODE).lower()
    key_fn = {
        'preference': score,
        'balance': balance_score,
        'combined': combined_score,
        'penalty': penalty_score,
        'geometric': geometric_score,
    }.get(mode, score)
    selected = max(resources, key=key_fn, default=None)
    if selected is not None:
        LOG.info(
            'Selected node [%s]: %s (pref: %.2f, bal: %.2f, comb: %.2f, pen(a=%.2f): %.2f, geom: %.2f, preference: %s, demand: %s)',
            mode, selected['node_name'], score(selected), balance_score(selected),
            combined_score(selected), float(penalty_alpha), penalty_score(selected),
            geometric_score(selected), preference, demand,
        )
    return selected


def parse_request(app_param):
    if not app_param:
        raise ValueError('ApplicationParameters are required')
    request = json.loads(bytes(app_param).decode('utf-8'))
    if not isinstance(request, dict):
        raise ValueError('ApplicationParameters must be a JSON object')
    if not isinstance(request.get('name'), str) or not request['name'].strip():
        raise ValueError('name is required')
    return request


def function_prefix(name):
    return Name.to_str(Name.normalize('/' + name.lstrip('/')))


def is_worker_node(node):
    labels = node.metadata.labels or {}
    return ('node-role.kubernetes.io/control-plane' not in labels
            and 'node-role.kubernetes.io/master' not in labels)


class SpyClient:
    def __init__(self, app):
        self.app = app

    @tracer.start_as_current_span('manager.spy.request', kind=trace.SpanKind.CLIENT)
    async def _get_resource(self, node_name):
        prefix = f'/{node_name}/spy/resource'
        span = trace.get_current_span()
        span.set_attribute('ndn.name', prefix)
        span.set_attribute('k8s.node.name', node_name)
        try:
            _, _, content = await self.app.express_interest(
                prefix, must_be_fresh=True, can_be_prefix=False, lifetime=2000)
            raw_text = bytes(content).decode('utf-8')
            resource = json.loads(raw_text)
            resource['node_name'] = node_name
            LOG.info('[Spy Response] Received from %s: %s', prefix, raw_text)
            return resource
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(trace.StatusCode.ERROR, str(exc))
            LOG.warning('Cannot get resources from %s: %s: %s', prefix, type(exc).__name__, exc)
            return None

    async def collect_resources(self, node_names):
        if not node_names:
            raise RuntimeError('Cannot find any K8s nodes')
        results = await asyncio.gather(*(self._get_resource(name) for name in node_names))
        resources = [resource for resource in results if resource is not None]
        if not resources:
            raise RuntimeError('Failed to collect resources from Spies')
        return resources


class NlsrClient:
    """NLSRルーティングテーブルをNDN Interest/Dataで取得するクライアント。

    NDNの標準仕様（NLSR Status Dataset）に基づき、
    指定されたルータのNLSRに対してInterestを送信し、
    そのルータ視点での全宛先への最短累積コスト一覧をDataパケットとして受信する。

    活用シナリオ:
        Manager がクライアント（Registerer）の接続先ルータ名を受け取り、
        そのルータ配下のNLSRに問い合わせることで、
        「クライアントから見た各ノードへのネットワーク距離」を取得できる。
        これにより、クライアントから最もネットワーク的に近いノード群を
        スコアリング前にフィルタリングできる（フィルタリングフェーズ）。
    """

    def __init__(self, app):
        self.app = app

    @tracer.start_as_current_span('manager.nlsr.request', kind=trace.SpanKind.CLIENT)
    async def get_routing_table(self, router_name):
        """指定ルータのNLSRルーティングテーブルをDataパケットとして取得する。

        Args:
            router_name: 問い合わせ対象のルータ名 (例: 'ndn-router-0')

        Returns:
            {宛先名: 最小累積コスト} の辞書。取得失敗時は空辞書。

        NDNプレフィックス:
            NLSR_ROUTER_PREFIX_FORMAT 環境変数で制御可能。デフォルト:
            /ndn/k8s/%C1.Router/<router_name>/nlsr/routing-table
            例: /ndn/k8s/%C1.Router/ndn-router-0/nlsr/routing-table
        """
        # %% → % のエスケープを元に戻してルータ名を埋め込む
        prefix = NLSR_ROUTER_PREFIX_FORMAT.replace('%%', '%') % router_name
        span = trace.get_current_span()
        span.set_attribute('ndn.name', prefix)
        LOG.info('Fetching NLSR routing table from: %s', prefix)
        try:
            _, _, content = await self.app.express_interest(
                prefix,
                must_be_fresh=True,
                can_be_prefix=True,
                lifetime=NLSR_INTEREST_TIMEOUT,
            )
            raw = bytes(content or b'')
            routing_table = parse_nlsr_routing_table(raw)
            LOG.info('NLSR routing table fetched: %d entries from %s', len(routing_table), router_name)
            for dest, cost in list(routing_table.items())[:5]:
                LOG.debug('  NLSR entry: %s -> cost=%s', dest, cost)
            return routing_table
        except (InterestNack, InterestTimeout) as exc:
            span.record_exception(exc)
            span.set_status(trace.StatusCode.ERROR, str(exc))
            LOG.warning('Cannot fetch NLSR routing table from %s (%s): %s', prefix, type(exc).__name__, exc)
            return {}
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(trace.StatusCode.ERROR, str(exc))
            LOG.warning('Unexpected error fetching NLSR routing table from %s: %s', prefix, exc)
            return {}


class SeedClient:
    def __init__(self, app):
        self.app = app
        router_name = router_code_prefix()
        self.upload_prefix = f'/{router_name}{SEED_CODE_PREFIX}'
        self.publisher = SegmentedNodeWrapper(app, serve=True)

    async def _send(self, node, request):
        with tracer.start_as_current_span('manager.seed.request', kind=trace.SpanKind.CLIENT,
                                         attributes={'k8s.node.name': node}):
            TraceContextTextMapPropagator().inject(request)
            app_param = json.dumps(request, ensure_ascii=False).encode('utf-8')
            LOG.info('Sending %s to Seed on %s: %s', request['type'], node, request['name'])
            LOG.info('Seed ApplicationParameters: %s', app_param.decode('utf-8'))
            _, _, content = await self.app.express_interest(
                f'/{node}/seed', app_param=app_param,
                must_be_fresh=True, can_be_prefix=True, lifetime=4000)
            response = bytes(content or b'').decode('utf-8')
            if not response.strip() or response.lstrip().startswith('Error:'):
                raise RuntimeError(f'Seed on {node} rejected request: {response}')
            if response.strip() != 'ACK':
                raise RuntimeError(f'Unexpected Seed response on {node}: {response}')
            return response

    @tracer.start_as_current_span('manager.publish.function')
    async def create(self, node, name, runtime, code, requirements, zip_content=None, source_file=None,
                     registerer_prefix=None, predicted_demand=None):
        request = {
            'type': 'CREATE', 'name': name, 'runtime': runtime,
            'requirements': requirements,
        }
        if registerer_prefix is not None:
            request['registerer_prefix'] = registerer_prefix
        if predicted_demand is not None:
            request['predicted_demand'] = predicted_demand
        if zip_content is not None:
            request['zip_content'] = await self.publisher.publish(
                f'{self.upload_prefix}/{name.lstrip("/")}/package', zip_content)
            request['source'] = source_file
        else:
            request['code_ref'] = await self.publisher.publish(
                f'{self.upload_prefix}/{name.lstrip("/")}', code.encode('utf-8'))
        return await self._send(node, request)

    async def delete(self, node, name):
        await self._send(node, {'type': 'DELETE', 'name': name})


class FunctionClient:
    def __init__(self, app):
        self.fetcher = SegmentedNodeWrapper(app)

    @tracer.start_as_current_span('manager.fetch.content')
    async def fetch_content(self, content_ref):
        trace.get_current_span().set_attribute('ndn.name', content_ref)
        LOG.info('Fetching segmented content: %s', content_ref)
        deadline = asyncio.get_running_loop().time() + CODE_FETCH_RETRY_TIMEOUT
        while True:
            try:
                return await self.fetcher.fetch(content_ref, must_be_fresh=True)
            except (InterestNack, InterestTimeout) as exc:
                if asyncio.get_running_loop().time() >= deadline:
                    raise
                LOG.warning('Cannot fetch %s yet (%s); retrying', content_ref, exc)
                await asyncio.sleep(2)

    @tracer.start_as_current_span('manager.fetch.code')
    async def fetch_code(self, code_ref):
        content = await self.fetch_content(code_ref)
        try:
            code = content.decode('utf-8')
        except UnicodeDecodeError as exc:
            raise ValueError('Function code must be UTF-8 text') from exc
        if not code.strip() or '\x00' in code or code.lstrip().startswith('Error:'):
            raise ValueError(f'Invalid function code response from {code_ref}')
        return code


class Manager:
    def __init__(self, app, api, namespace):
        self.app = app
        self.api = api
        self.namespace = namespace
        self.spy = SpyClient(app)
        self.nlsr = NlsrClient(app)
        self.seed = SeedClient(app)
        self.function = FunctionClient(app)
        self.tasks = set()

    def on_interest(self, name, interest_param, app_param):
        for prefix, handler, freshness in (
            ('/Manager/register', self.register, 1000),
            ('/Manager/delete', self.delete, 0),
        ):
            if Name.is_prefix(Name.from_str(prefix), name):
                task = asyncio.create_task(self.respond(name, app_param, handler, freshness))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)
                break

    async def respond(self, name, app_param, handler, freshness):
        received_at = time.time_ns()
        parent = Context()
        try:
            carrier = json.loads(bytes(app_param))
            if isinstance(carrier, dict):
                parent = TraceContextTextMapPropagator().extract(carrier, context=parent)
        except (ValueError, TypeError, UnicodeDecodeError):
            pass
        with tracer.start_as_current_span(
                f'manager.{handler.__name__}', context=parent, kind=trace.SpanKind.SERVER,
                start_time=received_at, attributes={'ndn.name': Name.to_str(name)}) as span:
            try:
                request = parse_request(app_param)
                span.set_attribute('ndn.function.name', request['name'])
                message = await handler(request)
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(trace.StatusCode.ERROR, str(exc))
                LOG.exception('Request failed: %s', Name.to_str(name))
                message = f'Error: {type(exc).__name__}: {exc}'
            self.app.put_data(name, content=message.encode('utf-8'), freshness_period=freshness)

    async def register(self, request):
        preference, demand = resolve_resource_requirements(request)
        runtime = request.get('runtime')
        if not isinstance(runtime, str) or not runtime.strip():
            raise ValueError('runtime is required')
        requirements = request.get('requirements', [])
        package = {}
        code = None
        zip_ref = request.get('zip_content')
        if zip_ref:
            if not isinstance(zip_ref, str):
                raise ValueError('zip_content must be an NDN name')
            source_file = request.get('source')
            if not isinstance(source_file, str) or not source_file.strip():
                raise ValueError('source is required when zip_content is provided')
            package['zip_content'] = await self.function.fetch_content(zip_ref)
            package['source_file'] = source_file
        else:
            code = await self.function.fetch_code(request.get('code_ref'))
            if not isinstance(code, str) or not code.strip() or '\x00' in code:
                raise ValueError('content must be nonempty text without NUL characters')

        with tracer.start_as_current_span('manager.filter.nodes') as filter_span:
            # K8sワーカーノード一覧を取得
            nodes = await asyncio.to_thread(self.api.list_node, _request_timeout=10)
            worker_nodes = [node.metadata.name for node in nodes.items if is_worker_node(node)]
            filter_span.set_attribute('filter.policy', NODE_FILTER_POLICY)
            filter_span.set_attribute('nodes.total', len(worker_nodes))

            # フィルタリング: NLSR近傍フィルタ + ランダムサンプリング
            # 環境変数 NODE_FILTER_POLICY で動作を制御:
            #   'ALL'    : フィルタなし (後方互換・デフォルト)
            #   'NLSR'   : クライアントルータのNLSR累積コストで上位M台に絞り込み
            #   'RANDOM' : ランダムにK台をサンプリング
            #   'HYBRID' : NLSR近傍 → ランダムサンプリングの2段階フィルタ (推奨)
            if NODE_FILTER_POLICY != 'ALL':
                # クライアントが接続しているルータ名を取得
                # (code_ref の先頭コンポーネント or client_router フィールド)
                client_router = extract_router_name_from_code_ref(request)

                routing_table = {}
                if client_router and NODE_FILTER_POLICY in ('NLSR', 'HYBRID'):
                    LOG.info('Fetching NLSR routing table from client router: %s', client_router)
                    routing_table = await self.nlsr.get_routing_table(client_router)
                    if not routing_table:
                        # NLSRが取得できなかった場合はManagerのルータへフォールバック
                        LOG.warning(
                            'NLSR routing table from client router "%s" is empty. '
                            'Falling back to Manager router.', client_router)
                        fallback_router = router_code_prefix()
                        routing_table = await self.nlsr.get_routing_table(fallback_router)
                elif NODE_FILTER_POLICY in ('NLSR', 'HYBRID'):
                    # client_router が特定できない場合はManagerのルータを使う
                    LOG.warning(
                        'Could not determine client router from request. '
                        'Using Manager router for NLSR lookup.')
                    fallback_router = router_code_prefix()
                    routing_table = await self.nlsr.get_routing_table(fallback_router)

                candidate_nodes = filter_candidate_nodes(worker_nodes, routing_table)
                filter_span.set_attribute('nodes.after_filter', len(candidate_nodes))
                LOG.info('Node filtering: %d → %d nodes (policy=%s)',
                         len(worker_nodes), len(candidate_nodes), NODE_FILTER_POLICY)
            else:
                candidate_nodes = worker_nodes

        with tracer.start_as_current_span('manager.collect.resources'):
            resources = await self.spy.collect_resources(candidate_nodes)
        with tracer.start_as_current_span('manager.select.node') as span:
            node = select_node(resources, preference, demand=demand)['node_name']
            span.set_attribute('k8s.node.name', node)
        # **package is expanded so create() receives zip_content and source_file as arguments.
        response = await self.seed.create(
            node, request['name'], runtime, code, requirements,
            registerer_prefix=request.get('registerer_prefix'),
            predicted_demand=demand, **package)
        return f'Success: Function resources created on {node}. Seed response: {response}'

    @tracer.start_as_current_span('manager.find.function')
    def get_delete_node(self, prefix):
        pods = self.api.list_namespaced_pod(
            self.namespace, label_selector='managed-by=ndn-seed-python', _request_timeout=10).items
        function_pod = next((pod for pod in pods
                             if (pod.metadata.annotations or {}).get('ndn-prefix') == prefix), None)
        if function_pod is None:
            return None
        if function_pod.spec.node_name:
            return function_pod.spec.node_name
        seeds = self.api.list_namespaced_pod(
            self.namespace, label_selector='app=seed', _request_timeout=10).items
        for pod in seeds:
            if (pod.spec.node_name and not pod.metadata.deletion_timestamp
                    and any(c.type == 'Ready' and c.status == 'True'
                            for c in (pod.status.conditions or []))):
                return pod.spec.node_name
        raise RuntimeError('Function resources remain but no ready Seed is available')

    async def delete(self, request):
        prefix = function_prefix(request['name'])
        if prefix == '/':
            raise ValueError('Cannot delete the root prefix')
        node = await asyncio.to_thread(self.get_delete_node, prefix)
        if node is None:
            return f'Success: Function {prefix} is already deleted'
        await self.seed.delete(node, request['name'])
        return f'Success: Function {prefix} deleted by Seed on {node}'


def main():
    provider = setup_tracing('manager')
    try:
        run()
    finally:
        if provider is not None:
            provider.shutdown()


def run():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
    config.load_incluster_config()
    namespace = Path('/var/run/secrets/kubernetes.io/serviceaccount/namespace').read_text().strip()
    app = create_app()
    manager = Manager(app, client.CoreV1Api(), namespace)
    app.route('/Manager')(manager.on_interest)
    try:
        app.run_forever()
    except KeyboardInterrupt:
        LOG.info('Manager stopped')


if __name__ == '__main__':
    main()
