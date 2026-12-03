# SRE rollout validation example (non-Git)

This example runs recurring canary validation without a Git repository:

```text
  observe (agent) ──▶ slo-probe (Verifier Job) ──▶ evaluate (agent + CEL gate)
```

- `WorkflowSchedule/checkout-canary-watch` runs every 300 seconds in `Interval`
  mode with `carryForwardOutput: true` under an `Exclusive` non-Git `scope`
  `PathLease` (`prod/checkout`, `writes: ["rollout/${ring}/**"]`) so concurrent
  rollout checks on the same ring never collide.
- `slo-probe` runs a digest-pinned `Verifier` Job receiving static parameters
  (`KSLIP_PARAM_SERVICE`, `KSLIP_PARAM_RING`, `KSLIP_PARAM_REVISION`) and
  upstream `inputsFrom` values (`KSLIP_INPUT_OBSERVEDERRORRATE`,
  `KSLIP_INPUT_OBSERVEDP99MS`, and `KSLIP_INPUTS`).
- `evaluate` enforces the SLO threshold with a CEL `successWhen` gate
  (`output.healthy == true && output.action != 'rollback'`).

## Apply

```sh
kubectl create namespace team-a
kubectl --namespace team-a apply -f examples/sre-rollout/01-schemas.yaml
kubectl --namespace team-a apply -f examples/sre-rollout/02-agents.yaml
kubectl apply -f examples/sre-rollout/03-verifier.yaml
kubectl --namespace team-a apply -f examples/sre-rollout/04-recipe.yaml
kubectl --namespace team-a apply -f examples/sre-rollout/05-schedule.yaml
kubectl --namespace team-a get workflowschedules,workflowruns,pathleases --watch
```
