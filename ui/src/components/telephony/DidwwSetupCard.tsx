"use client";

import { useEffect, useState } from "react";
import { toast } from "sonner";

import { didwwSetupAction, didwwSetupStatus } from "@/client/sdk.gen";
import type { DidwwAction, DidwwPreview, DidwwStatus, PhoneNumberResponse } from "@/client/types.gen";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent,
  AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { detailFromError } from "@/lib/apiError";
import { useAuth } from "@/lib/auth";

function didId(number?: PhoneNumberResponse) {
  const provider = number?.extra_metadata?.provider;
  return provider && typeof provider === "object" && "did_id" in provider &&
    typeof provider.did_id === "string" ? provider.did_id : undefined;
}

interface Props {
  configId: number;
  numbers: PhoneNumberResponse[];
  canManage: boolean;
  onChanged: () => void;
}

export function DidwwSetupCard({ configId, numbers, canManage, onChanged }: Props) {
  const { getAccessToken } = useAuth();
  const [status, setStatus] = useState<DidwwStatus>();
  const [endpoint, setEndpoint] = useState("");
  const receivers = Object.keys(status?.endpoints ?? {});
  const target = receivers.includes(endpoint) ? endpoint : receivers[0];
  const receiver = target ? status?.endpoints[target] : status?.receiver && status.receiver + ":5060";
  const trunk = target ? status?.trunks[target] : status?.inbound_id;
  const calling = status?.local_testing || status?.public_outbound;
  const [numberId, setNumberId] = useState<number>();
  const [preview, setPreview] = useState<DidwwPreview>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const active = numbers.filter((n) => n.is_active);
  const selected = active.find((n) => n.id === numberId);
  const synced = didId(selected);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      const token = await getAccessToken();
      const result = await didwwSetupStatus({
        headers: { Authorization: `Bearer ${token}` },
        path: { config_id: configId },
      });
      if (cancelled) return;
      if (result.error) setError(detailFromError(result.error));
      else setStatus(result.data);
    }
    load().catch(() => {
      if (!cancelled) setError("Could not load DIDWW status. Refresh to retry.");
    });
    return () => { cancelled = true; };
  }, [configId, getAccessToken]);

  async function run(action: DidwwAction["action"], policy?: DidwwAction["transfer_policy"]) {
    if (!canManage || busy) return;
    setBusy(true);
    setError("");
    try {
      const token = await getAccessToken();
      const result = await didwwSetupAction({
        headers: { Authorization: `Bearer ${token}` },
        path: { config_id: configId },
        body: action === "transfer_policy" ? { action, transfer_policy: policy } :
          action === "sync_egress" ? {
            action, egress: status?.egress,
            confirmation: status?.outbound_id + ":" + status?.previous_egress.join(","),
          } : {
            action, number_id: numberId,
            ...(target ? { endpoint: target, egress: status?.egress } : {}),
            confirmation: action === "approve" ? selected?.address_normalized : preview?.confirmation,
          },
      });
      if (!result.data) {
        setError(detailFromError(result.error));
        return;
      }
      setStatus(result.data.status);
      if (result.data.preview) {
        setPreview(result.data.preview);
      } else {
        toast.success(action === "confirm" ? "DIDWW route verified" : "DIDWW setup updated");
        if (action !== "check") onChanged();
      }
    } catch {
      setError("Could not verify setup. Check DIDWW before retrying.");
    } finally {
      setBusy(false);
    }
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle>DIDWW setup</CardTitle>
        <CardDescription>
          Preparing a trunk creates or checks it in DIDWW.
          Assigning an agent does not change routing. Deleting here leaves carrier routes and trunks intact.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-4 text-sm">
        {error && <p role="alert" className="text-destructive">{error}</p>}
        {status && (
          <>
            {status.has_key ? (
              <div className="flex flex-wrap items-center justify-between gap-2">
                <p>API read access: numbers {status.access.dids ? "available" : "denied"},
                  inbound {status.access.voice_in_trunks ? "available" : "denied"},
                  outbound {status.access.voice_out_trunks ? "available" : "denied"}.</p>
                {canManage && (
                  <Button size="sm" variant="outline" disabled={busy} onClick={() => run("check")}>
                    Check access
                  </Button>
                )}
              </div>
            ) : <p>Manual setup. Add an API key in Edit to sync numbers and manage trunks.</p>}
            {canManage && (status.access.dids || calling) && (
              <label className="flex flex-wrap items-center gap-2">
                Setup number
                <select
                  className="rounded-md border bg-background p-2"
                  disabled={busy}
                  value={numberId ?? ""}
                  onChange={(event) => setNumberId(Number(event.target.value) || undefined)}
                >
                  <option value="">Select a number</option>
                  {active.map((n) => (
                    <option key={n.id} value={n.id} disabled={!calling && !didId(n)}>
                      {n.address} · {n.inbound_workflow_name || "No agent"}
                    </option>
                  ))}
                </select>
              </label>
            )}
            <div className="grid gap-4 md:grid-cols-2">
              <section className="space-y-2 rounded-md border p-3">
                <h3 className="font-medium">Inbound</h3>
                {target && <label>Receiver endpoint
                  <select value={target} disabled={busy || !!preview}
                    onChange={(event) => setEndpoint(event.target.value)} className="ml-2 rounded-md border bg-background p-2">
                    {receivers.map((id) => <option key={id} value={id}>{id} · {status.endpoints[id]}</option>)}
                  </select>
                </label>}
                <p>{receiver
                  ? `Receiver: ${receiver} UDP. Use +{DID} and digest authentication without registration.`
                  : "Ask the operator for a public Dograh SIP receiver before preparing a trunk."}</p>
                {trunk && <p className="break-all">Trunk: {trunk}</p>}
                {!status.routing_enabled && <p>Route changes disabled until the receiver is ready.</p>}
                {!!status.verified_routes.length && <p>Previously verified: {status.verified_routes.join(", ")}</p>}
                {canManage && status.access.voice_in_trunks && (
                  <div className="flex flex-wrap gap-2">
                    <Button size="sm" variant="outline" disabled={busy || !receiver} onClick={() => run("inbound")}>
                      {trunk ? "Verify inbound trunk" : "Prepare inbound trunk"}
                    </Button>
                    <Button size="sm" disabled={busy || !synced || !selected?.inbound_workflow_id || !trunk}
                      onClick={() => run("preview")}>
                      Preview route
                    </Button>
                  </div>
                )}
              </section>
              <section className="space-y-2 rounded-md border p-3">
                <h3 className="font-medium">Outbound · {status.attested_number ? "Approval recorded for " + status.attested_number : "Approval unconfirmed"}</h3>
                {canManage && calling && status.outbound_credentials && (
                  <div className="space-y-2">
                    <p>{status.public_outbound
                      ? "Live calls: confirm you have restricted both SIP and RTP to the listed IPs in DIDWW."
                      : "Local test peer only. Use test credentials and the authorized default or trunk number. This does not enable live calls."}</p>
                    <Button size="sm" disabled={busy || !selected} onClick={() => run("approve")}>
                      I confirm DIDWW approval for {selected?.address ?? "the selected number"}
                    </Button>
                  </div>
                )}
                <p>Ask the DIDWW owner to verify calling approval separately from API access.</p>
                <p>{status.source
                  ? `Restrict SIP and RTP to ${target ? status.egress.join("/32, ") : status.source}/32. Only the selected caller ID is allowed.`
                  : "Ask the operator to set the public SIP and RTP source IP."}</p>
                {canManage && target && status.outbound_id && (status.pending_egress || status.previous_egress.join() !== status.egress.join()) && (
                  <div className="space-y-2">
                    {status.pending_egress && <p>Pending IP change: {status.pending_egress.join(", ")}. Check the carrier settings before applying the current list.</p>}
                    <p>Last verified: {status.previous_egress.join(", ")}. Restrict SIP and RTP to {status.egress.join(", ")}. This resets approval and transfer limits.</p>
                    <Button disabled={busy} onClick={() => run("sync_egress")}>Confirm IP changes</Button>
                  </div>
                )}
                {status.outbound_id && <p className="break-all">Trunk: {status.outbound_id}</p>}
                {status.outbound_id && !status.outbound_credentials && <p>Credentials masked. Enter the original SIP pair in Edit.</p>}
                {canManage && status.access.voice_out_trunks && (
                  <Button size="sm" variant="outline"
                    disabled={busy || !synced || !status.source || Boolean(status.outbound_did && synced !== status.outbound_did)}
                    onClick={() => run("outbound")}>
                    {status.outbound_id ? "Verify outbound trunk" : "Prepare outbound trunk"}
                  </Button>
                )}
              </section>
            </div>
            {canManage && calling && (status.attested_number || status.transfer_policy) && (
              <form className="space-y-3 rounded-md border p-3"
                key={JSON.stringify([configId, status.transfer_policy])}
                onSubmit={(event) => {
                  event.preventDefault();
                  const fields = new FormData(event.currentTarget);
                  run("transfer_policy", {
                    destinations: String(fields.get("destinations")).split(/[,\s]+/).filter(Boolean),
                    max_seconds: Number(fields.get("maximum")),
                    daily_seconds: Number(fields.get("budget")),
                  });
                }}>
                <h3 className="font-medium">Local phone transfers · {status.transfer_policy ? "Configured" : "Off"}</h3>
                <p>Each transfer uses another call slot. Only the two parties hear the conversation after answer.</p>
                <label className="block">Allowed numbers or prefixes (comma-separated)
                  <Input required name="destinations" placeholder="+14155550123, +4420*"
                    defaultValue={status.transfer_policy?.destinations.join(", ")} />
                </label>
                <div className="grid gap-3 sm:grid-cols-2">
                  <label>Maximum seconds per transfer
                    <Input required type="number" name="maximum" min={1} max={900}
                      defaultValue={status.transfer_policy?.max_seconds ?? 600} />
                  </label>
                  <label>Seconds per rolling 24 hours
                    <Input required type="number" name="budget" min={1} max={2764800}
                      defaultValue={status.transfer_policy?.daily_seconds} />
                  </label>
                </div>
                <p>The budget must cover a full transfer. Unconfirmed calls use the full reservation.</p>
                <div className="flex gap-2">
                  <Button size="sm" disabled={busy || !status.attested_number}>Save transfer limits</Button>
                  {status.transfer_policy && (
                    <Button type="button" size="sm" variant="outline" disabled={busy}
                      onClick={() => run("transfer_policy", null)}>Disable transfers</Button>
                  )}
                </div>
              </form>
            )}
            <p className="text-muted-foreground">
              Missing permissions or masked credentials? Use Edit to enter the original SIP username
              and password for either direction. Do not rotate credentials on shared trunks.
            </p>
          </>
        )}
        <AlertDialog open={canManage && !!preview} onOpenChange={(open) => !open && setPreview(undefined)}>
          <AlertDialogContent>
            <AlertDialogHeader>
              <AlertDialogTitle>Change the route for {preview?.address}?</AlertDialogTitle>
              <AlertDialogDescription className="break-words">
                Agent #{preview?.workflow}. Current trunk: {preview?.previous ?? "Unassigned"}.
                New trunk: {preview?.target} at {preview?.ip}:{preview?.port ?? 5060}. This can interrupt live calls.
                Only confirm after verifying the receiver. The preview expires in five minutes.
              </AlertDialogDescription>
            </AlertDialogHeader>
            <AlertDialogFooter>
              <AlertDialogCancel>Cancel</AlertDialogCancel>
              <AlertDialogAction disabled={busy || !status?.routing_enabled} onClick={() => run("confirm")}>
                Confirm route
              </AlertDialogAction>
            </AlertDialogFooter>
          </AlertDialogContent>
        </AlertDialog>
      </CardContent>
    </Card>
  );
}
