# tollgate: engineering guide

## Business requirements

Platform teams need useful traces when traffic spikes or an exporter slows down.

**Required outcome**: Retain error evidence and prevent sensitive attributes from reaching the exporter.

**Acceptance scenario**: Send healthy and failed synthetic spans with a marker in a redacted field. Confirm the failure is visible without the marker, then pause the exporter and observe queue limits.

## Architecture

```mermaid
flowchart LR
    A["OTLP receivers"] ==> B["Bounded queue"] ==> C["Redaction and sampling"] ==> D["Export retries"] ==> E["Trace backend"]
```

**Implementation and design references**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · [docs/SAMPLING.md](docs/SAMPLING.md) · [docs/SDLC.md](docs/SDLC.md) · [docs/OPERATIONS.md](docs/OPERATIONS.md)

**Design tradeoff**: Higher retention increases export load. Monitor queue pressure and dropped spans together before tuning thresholds.

## Software development lifecycle

This is a proposed change and release process. The checks below are acceptance criteria, not a historical test report.

1. **Plan**: Record the affected user journey and a reproducible example of the current behavior. Use the acceptance scenario above as the starting point.
2. **Design**: Identify the boundary that changes in the diagram. Describe the input, expected result and failure behavior before changing the implementation.
3. **Build**: Keep the change and its fixture together. Update the linked reference if the observable behavior changes.
4. **Verify**: Run go test ./... and repeat the outage scenario with a disposable collector. Compare accepted and exported counts after recovery.
5. **Release and maintain**: Record the revision, environment and observed results. Recheck the acceptance scenario after publication. If it regresses, restore the last verified revision and attach the failing example to the follow-up issue.

## Future enhancements

These proposals are outside the current release commitment.

* **Next**: Preview retention policies against a saved traffic mix before rollout.
* **Later**: Break down discarded traces by policy and service without adding high-cardinality labels.

## Reuse

The [MIT license](LICENSE) covers original contributions by Rupeshwar Rao. Other contributors retain their rights. Third-party code, course materials, datasets, media and dependencies remain subject to their respective terms.
