// Package hubworker runs each person's worker in a container of its own, which the Family Hub starts on the module's
// request (family-hub docs/CONTRACT.md, "Workers"). A worker that runs in its own container leaves through its
// family's own tunnel when the family put the module there.
//
// The module never calls the hub: it asks for a worker over the hub's requests channel. The worker then dials the main
// process (HUB_MODULE_URL) and opens two links, each an HTTP/1.1 request that is upgraded to a raw stream:
//
//	GET /worker/v1/link?link=account    the main process asks, the worker answers (ipc.Client and ipc.Serve)
//	GET /worker/v1/link?link=records    the worker asks, the main process answers (ipc.NewCaller and ipc.ServeCalls)
//	Connection: Upgrade
//	Upgrade: whatsapp-worker/1
//	Hub-Worker-Id: w-<16 hex>           HUB_WORKER_ID
//	Authorization: Bearer <token>       HUB_WORKER_TOKEN
//
// The answer is 101 and then the link's own frames (internal/ipc), or an empty 401 for a worker the main process does
// not wait for: an unknown id, a wrong token, a link that is open already. The hub answers the module's request only
// once the container runs, so a worker may be earlier than its token: it asks again for a while.
package hubworker

// The links of a worker.
const (
	LinkPath     = "/worker/v1/link"
	LinkParam    = "link"
	LinkAccount  = "account"
	LinkRecords  = "records"
	LinkProtocol = "whatsapp-worker/1" // the Upgrade header
	HeaderID     = "Hub-Worker-Id"
)

// Kind is the worker's name in hub-module.yaml (workers.person).
const Kind = "person"
