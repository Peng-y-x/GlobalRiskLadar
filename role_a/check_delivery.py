"""Read-only cross-ticket checks against the committed Person 1, 2 and 3 evidence."""
import json
from pathlib import Path
from verify_handoff import verify_summary

ROOT=Path(__file__).resolve().parents[1]


def read(name):
    return json.loads((ROOT/name).read_bytes())


def check(test,problem):
    if not test:
        raise ValueError(problem)


def partitions(cycle):
    result={}
    for row in cycle["offsets"]:
        key=(row["topic"],row["partition"])
        check(key not in result,"Repeated partition")
        check(row["first"]==0 and row["last"]+1==row["count"],"Non-contiguous offsets")
        result[key]=row["count"]
    check(set(result)=={("grr-v2-live-"+f,n) for n in range(8) for f in ("events","mentions")},"Partition coverage")
    check(sum(result.values())==cycle["source_rows"],"Delivery count differs from source")
    return result


def reconcile():
    original=verify_summary()
    prior=read("role_a/dataproc-evidence.json")
    check(set(prior["comparison"])=={"clean","before","after"},"Delta controls missing")
    check(all((s["rows"],s["delta_version"])==(1566,0) for s in prior["comparison"].values()),"Delta restart")
    p2="docs/parsing-scoring/"
    history=read(p2+"evidence/historical-recheck-20261212.json")
    phases=original["phases"]
    check(history["source_rows"]==original["total_rows"] and
          history["source_releases"]==original["release_count"] and
          history["core_rows"]==phases["evaluation"]["rows"]+phases["warmup"]["rows"] and
          history["gkg_rows"]==phases["case"]["rows"],"Historical input mismatch")
    check(history["consumer_status"]=="HISTORICAL_INDEPENDENT_CONSUMER_OK","Consumer status")
    replay=read(p2+"B10_A09_INTEGRATION.json")
    check(replay["canonical_batch_exact"] and replay["committed_retries_exact"] and
          replay["parser_rejected"]==replay["transport_quarantine"]==0 and
          replay["deliveries"]-replay["duplicates"]==replay["parser_accepted"]==100 and
          replay["deliveries"]==110 and replay["numeric_scores"]==0,"A09 to B10 parity")
    kafka=read(p2+"evidence/shared-v2-integration.json")
    check(kafka["reader_exit"]==0 and kafka["status"]=="SHARED_V2_INTEGRATION_VERIFIED"
          and kafka["alerts_enabled"] is False and len(kafka["source_slot_checks"])>=2
          and all(s["all_source_payload_hashes_verified"] for s in kafka["source_slot_checks"]),"P2 v2 health")
    first,second=map(partitions,kafka["cycles"][:2])
    check(all(second[k]>=v for k,v in first.items()),"Offset regression")
    growth=sum(second.values())-sum(first.values())
    check(growth==3049,"Unexpected incremental sample")
    p3="reports/person3/"
    core=read(p3+"retrospective-evaluation/summary.json")
    audit=read(p3+"retrospective-evaluation/independent_audit.json")
    variants=read(p3+"c08-comparisons/summary.json")
    parity=read(p3+"c08-comparisons/audit.json")
    check(core["primary_exposure_eligible_days"]==audit["supported_2024"]==218 and
          core["max_prior_valid_days_2024"]==audit["max_prior_days"]==217 and
          core["primary_threshold_eligible_days"]==audit["threshold_available_2024"]==0 and
          audit["all_primary_thresholds_null"] and core["disruptions_2024"]==41 and
          core["evaluable_disruptions"]==0,"Exposure support mismatch")
    check(parity["all_feature_component_keys_reconciled"] and parity["duplicates"]==0 and
          parity["core_score_max_abs_difference"]<=1e-9 and
          len(variants["variants"])==7 and variants["common_eligible_asset_days"]==0
          and variants["formal_alerts_enabled"] is False,"C08 status or inputs")
    return dict(rows=history["source_rows"],releases=history["source_releases"],
                p2_kafka_rows=sum(second.values()),p2_delta=growth,p2_replay=replay["parser_accepted"],
                p3_exposures=audit["supported_2024"],p3_common_days=variants["common_eligible_asset_days"],
                alert_metrics=None,reason="No common eligible asset-days",publication=False)


if __name__=="__main__":
    print("P1_HANDOFF_OK",json.dumps(reconcile(),sort_keys=True))
