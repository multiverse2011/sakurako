[![Sakurako](ui/logo.svg)](https://github.com/multiverse2011/sakurako)

# Sakurako

複数の [Mirakurun](https://github.com/Chinachu/Mirakurun) を、1 つの接続先にまとめるゲートウェイです。Mirakurun のチャンネルや番組表を集約し、 Mirakurun から放送ストリームを中継します。

```mermaid
flowchart LR
  app[視聴・録画アプリ] --> Sakurako
  Sakurako --> A[Mirakurun A]
  Sakurako --> B[Mirakurun B]
```

Mirakurun 本体にも、他の Mirakurun をリモートチューナーとして登録して束ねる仕組みがあります。[Mirakurun 公式ドキュメント](https://github.com/Chinachu/Mirakurun/blob/master/doc/Mirakuruns.md)

Sakurako では複数の地域を混在させることを目的に実装しています。

> [!WARNING]
> Sakurako には認証機能がありません。接続できる人は誰でも放送を視聴でき、管理画面で設定やログを閲覧できます。信頼できるネットワーク内でのみ使用し、外部公開しないでください。

## 必要なもの

- 設定済みの Mirakurun
- Docker Compose（Go で直接動かす場合は「[開発](#開発)」を参照）

## 導入

以下を `sakurako.json` として保存し、URL を各 Mirakurun の接続先に変更します。

```json
{
  "backends": [
    {"id": "a", "url": "http://192.168.1.10:40772/api"},
    {"id": "b", "url": "http://192.168.2.10:40772/api"}
  ]
}
```

同じディレクトリに `compose.yml` を作ります。

```yaml
services:
  sakurako:
    image: ghcr.io/multiverse2011/sakurako:latest
    restart: unless-stopped
    volumes:
      - ./sakurako.json:/etc/sakurako/sakurako.json:ro
    ports:
      - "127.0.0.1:40772:40772"
```

```sh
docker compose up -d
```

`ports` は `ホスト側:コンテナ側` です。コンテナ側は `listen`（既定 `:40772`）と合わせ、ホスト側は自由に変えられます。同じホストで Mirakurun が 40772 を使っている場合は、`127.0.0.1:40773:40772` のようにホスト側だけ変更してください。

以下の `40772` は、ホスト側のポートに読み替えてください。

- 同じホストのアプリ: `http://localhost:40772`
- 同じ Compose 内のアプリ: `http://sakurako:40772`（コンテナ間はコンテナ側のポートを使うため、ホスト側を変えても 40772 のまま）
- 管理画面: `http://localhost:40772/ui/`、API ドキュメント: `/ui/docs.html`

管理画面の Settings の Runtime には、実行環境（Docker / Podman / Kubernetes / Native）・ホスト名・メモリ使用量（RSS）などが表示されます。Docker ではホスト名がコンテナ ID になるため、分かりやすい名前にしたい場合は compose の `hostname:` を指定してください。

管理画面の Settings に表示される `Listen` はコンテナ内で待ち受けているアドレスで、ブラウザで開いているアドレスは `Accessed via` に表示されます。

`backends[].url` に Compose のサービス名や `host.docker.internal` を指定すると、管理画面の Mirakurun へのリンクがブラウザから開けません。その場合は `backends[].ui_url` にブラウザから開ける URL を指定してください。

Linux の Docker で `host.docker.internal` を使うには、compose に `extra_hosts: ["host.docker.internal:host-gateway"]` が必要です。同じホストの Mirakurun を `localhost` で指定すると、コンテナ自身を指すため接続できません。

信頼できる LAN の別の PC から使う場合は、`ports` の `127.0.0.1` をホストの LAN 側 IP アドレスに変更してください。管理画面と API（配信を含む）の両方に、そのアドレスへ到達できる端末から接続できます。Docker が公開したポートは ufw のルールを迂回する場合があります。

Runtime の Environment は、目印（`/.dockerenv` など）のある Docker / Podman / Kubernetes だけを判定します。それ以外のコンテナで動かした場合も Native と表示されます。

## 設定

設定は `sakurako.json` に記述します。変更後は `docker compose restart sakurako` で再起動してください。

| 項目 | 既定値 | 説明 |
| --- | --- | --- |
| `listen` | `:40772` | 待ち受けるアドレスとポート |
| `backends[].id` | 必須 | 接続先の一意の名前。英数字・`_`・`-` が使用可能 |
| `backends[].url` | 必須 | Mirakurun の API URL（末尾に `/api`） |
| `backends[].priority` | `0` | 配信元の優先度。0 以上で、大きい値を優先 |
| `backends[].ui_url` | `url` から `/api` を除いたもの | 管理画面から開く Mirakurun の URL。ブラウザから `url` に届かない場合に指定 |
| `backends[].service_domain` | 接続先ごとに区別 | 同じ放送を提供する接続先を冗長化する場合に、同じ値を指定 |
| `channel_names` | `virtual` | チャンネル名に接続先の ID を付加。`upstream` で元の名前を使用 |
| `sync_seconds` | `30` | 番組情報などの同期間隔（秒） |
| `catalog_timeout_seconds` | `20` | 接続先ごとの情報取得の制限時間（秒） |
| `max_stale_seconds` | `3600` | 最後に取得できた情報の有効期間（秒） |
| `stream_timeout_seconds` | `30` | 配信の接続・読み書きの制限時間（秒） |
| `update_check` | `true` | GitHub Releases へのアップデート確認。`false` で無効 |

`max_stale_seconds` は `sync_seconds + catalog_timeout_seconds` 以上にします。[設定例](sakurako.example.json)も参照してください。

`catalog_timeout_seconds` の既定値は 20 秒です（v0.3.0 までは 10 秒）。v0.3.0 以前から更新する場合、`catalog_timeout_seconds` を省略したままだと `max_stale_seconds` が `sync_seconds + 20` 未満の設定（例: `sync_seconds` 30・`max_stale_seconds` 40）は起動に失敗します。`max_stale_seconds` を上げるか、`"catalog_timeout_seconds": 10` を明示してください。

`update_check` が `true` のとき、起動時に 1 回、その後 6 時間ごとに GitHub Releases の最新安定版を確認し、稼働中のバージョンより新しいときだけ管理画面のロゴ横に `Update available (v0.5.0)` のリンクを表示します。比較できない `dev` ビルドでは表示しません。確認に失敗した場合は確認不能として扱い、次の確認で再試行します（稼働中のバージョンとダッシュボードはそのまま表示されます）。`false` にすると GitHub へは問い合わせませんが、稼働中のバージョンは表示されます。

`channel_names` に `upstream` を指定すると、接続先が違っても同じ名前のチャンネルは 1 つにまとまります。同じ `service_domain` を設定した接続先どうしで、同じ名前のチャンネルが別の放送（`networkId` が異なる）を指している場合、そのチャンネルは優先度が最も高い接続先と同じ `networkId` のソースだけを残します（同じ放送の予備はそのまま使えます）。別の放送へは切り替えず、優先度が最も高い接続先の情報が古くなった場合も、同じ `networkId` の予備が使えなければそのチャンネルの配信を止めます。同じ `service_domain` に同じ放送の予備が無ければ、別の `service_domain` にある同名チャンネルにも切り替えません。この競合は `/healthz` の `conflicting_channels` とログに表示され、`conflicting_service_ids` と同じく `/healthz` は 503（`ready: false`）になります。

競合の判定には、最後に取得できたサービス情報を持つ接続先をすべて使います。そのため次の制約があります。

- BS/CS では `networkId` が多くの放送で共通なので、別の放送を指していてもこの仕組みでは検出できません。実質的には GR 向けの保護です。
- sakurako の起動直後、優先度が最も高い接続先からまだ一度もサービス情報を取得できていない場合は、競合を検出できません。

## 仕組み

- **情報の集約**：各 Mirakurun のサービス・番組情報を定期的に取得します。チャンネル名は `tokyo-3237` のように接続先ごとに区別します。
- **配信元の選択**：接続先の状態と `priority` に応じて選びます。チューナーの割り当てやデコードは Mirakurun が行います。配信途中で失敗した接続先は 10 秒間クールダウンします。他に使える候補が無い場合は、そのクールダウン中の接続先や、直近の情報取得に失敗した接続先も試します。チューナー不足などサービス・チャンネル単位のクールダウンは、この場合も守ります。一度も情報を取得できていない接続先と、最後に取得できた情報が `max_stale_seconds` より古い接続先は対象に含みません。
- **配信の共有**：同じ放送への要求は、条件が合えば Mirakurun への 1 接続にまとめます。購読者が未読のまま 16 MiB を超えて遅れた場合、その購読者だけを切断します。
- **状態の確認**：管理画面で接続状況・転送レート・設定・ログを確認できます。同期状態や ID の競合は `/healthz` でも確認できます。

## 制限事項

- Mirakurun のすべての API に対応しているわけではありません。対応範囲は [OpenAPI 定義](openapi.yml)を参照してください。
- 異なる `service_domain` で同じ `networkId`・`serviceId` が見つかると、該当するサービスと番組を除外します。同じ放送であることを確認したうえで `service_domain` を揃えてください。
- 認証・TLS 終端・利用数制限はありません。管理画面には設定やログも表示されるため、信頼できるネットワーク内で使用してください。

## 開発

Go 1.27.3 以上が必要です。

```sh
go build -o sakurako .
./sakurako -config sakurako.json
```

テスト：

```sh
go test -race ./...
go vet ./...
```

API 定義は `internal/apidocs/spec.go` を編集し、`go generate ./...` で更新します。
Mirakurun のモックは `go run ./cmd/mockmirakurun -h` を参照してください。

## ライセンス

[MIT](LICENSE)。同梱の Scalar も MIT ライセンスです。
