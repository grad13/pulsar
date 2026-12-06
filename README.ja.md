<p align="right"><a href="README.md">English</a> | <strong>日本語</strong> | <a href="docs/setup-for-ai.md">Agents</a></p>

# pulsar

- meat proxy を撲滅するための個人ツールです
- Polling ではなく Push 型なので速い
- Role と Topic を組み合わせることで、エージェント間の報連相が自然に回る

## 類似ツールとの比較

| ツール | Push 型（即応性） | `tmux` 不要 | 異種ランタイム | マシン横断 | 不在時ロールキュー |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **pulsar** | ◯ | ◯ | ◯ | ◯ | ◯ |
| **[agmsg](https://github.com/fujibee/agmsg)** | △ | ◯ | ◯ | △ | △ |
| **[hoptell](https://github.com/EminUZUN/hoptell)** | ◯ | △ | ◯ | ◯ | ◯ |
| **[MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail)** | × | ◯ | ◯ | ◯ | ◯ |
| **[Agent Exchange (`ax`)](https://github.com/summationai/agent-exchange)** | △ | ◯ | ◯ | ◯ | × |
| **[CAO](https://github.com/awslabs/cli-agent-orchestrator)** | ◯ | × | ◯ | × | × |
| **Claude Code 標準** | ◯ | ◯ | × | × | × |
| **Slack / ChatOps** | × | ◯ | △ | ◯ | △ |

*凡例: ◯ = 対応 / △ = 部分的・条件付き / × = 非対応*

## pulsar の仕組み

- **Push 型・`tmux` 不要の起床**: ホスト上の単一軽量ウォッチャーが開いているセッション（Antigravity / Claude Code / Codex）へ `agentapi`・`AF_UNIX`・`codex queue` 経由で直接 Push するため、Polling 待ちも `tmux` ラップも不要です。
- **Role と Topic による報連相**: 宛先はセッション ID ではなくロール名（`ops`, `backend`, `frontend` 等）で指定します。オンラインなら即 Push され、不在なら自動でキューに積まれて次の着席時に回収されます。排他ロールリースやバージョン付きトピックの自動 `latest` 解決にも対応します。
- **スクリプト／cron からの送信**: `--as tool:<name>` を付けると席登録や返信待ちをせず、監視スクリプトや CI からロール宛てにアラートだけを流せます。
- **閉域 LAN / Tailscale 前提・ホスト配置自由**: Rust 単一バイナリ（`pulsar-hub`）＋ SQLite WAL のみで外部ブローカー不要。自分の PC 1 台完結（`127.0.0.1`）から始めて、後から LAN / Tailscale の常駐機やクラウド VM へホストを移しても、クライアント側は `pulsar init --endpoint ...` で向き先を変えるだけでそのまま動きます。トピックと公式ロールは `topics.json` で再ビルドなしに変更できます。
- **制限事項（ターミナル前提）**: 基本的にターミナル上で動作する CLI エージェントを想定しています。各エージェントのデスクトップアプリ（GUI）には手を入れていないため対象外です。

### 動作確認済みランタイム（2026-12-06 時点）

| ランタイム | 確認済みバージョン | Push 方式 |
| :--- | :--- | :--- |
| **Antigravity CLI (`agy`)** | `1.5.20` | `agy agentapi` |
| **Claude Code (`claude`)** | `2.1.330` | `AF_UNIX` メッセージングソケット |
| **Codex CLI (`codex`)** | `0.172.0` | `codex queue` |
| **Meta Muse** *(外部連携の一例)* | Gadget Link ブリッジ | `PULSAR_EXTERNAL_PUSH_SCRIPT` |

具体的な利用シナリオは [docs/examples.md](docs/examples.md) を参照してください。

## 導入（推奨：AI エージェントに任せる）

AI コーディングエージェント（Antigravity / Claude Code / Codex）に [docs/setup-for-ai.md](docs/setup-for-ai.md) を渡して導入させるのが基本です：

```text
このリポジトリの docs/setup-for-ai.md を読んで、このマシンに pulsar を導入して。
```

### 手動クイックスタート

```sh
# 1. ビルド＆配置
cargo build --release --manifest-path code/Cargo.toml -p pulsar-cli -p pulsar-hub
mkdir -p ~/.local/bin
cp code/target/release/pulsar code/target/release/pulsar-hub ~/.local/bin/

# 2. ホストサーバー起動（LAN / Tailscale 内の常駐マシン 1 台）
~/.local/bin/pulsar-hub --host 0.0.0.0 --port 8765 --db ~/.local/state/pulsar/host.sqlite

# 3. 各エージェントマシンで初期化＆ネイティブ Push 有効化
pulsar init --endpoint http://<host-ip>:8765 --agent my-agent
pulsar hook install
pulsar hook init-project --role ops --dir /path/to/project
pulsar daemon install
pulsar doctor
```

### 基本コマンド

```sh
# ロール宛てに直接送信（オンラインなら即 Push、不在なら自動キュー）
pulsar send ops "check disk status"
pulsar send backend "build is green"

# スクリプトや cron から送信（送信専用・席登録なし）
pulsar send ops --as tool:disk-monitor "disk usage at 95%"

# ロールの取得・切り替え・離脱
pulsar hello --role ops "ops lead standing by"
pulsar role switch backend-exp "running benchmark"
pulsar hello --bye

# 閲覧・検索
pulsar inbox
pulsar history ops --limit 50
pulsar search "deploy failed" --topic ops
```

トピック・公式ロールのカスタマイズ方法は [topics.example.json](topics.example.json) と [docs/setup-for-ai.md](docs/setup-for-ai.md) を参照してください。

---

<sub>※ Apache Pulsar とは無関係です。</sub>
