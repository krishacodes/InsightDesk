from langchain_core.tools import tool

from backend.database.supabase import (
    get_cases,
    get_case_history_bulk,
)

from backend.services.spike_detection import detect_spikes_bulk


@tool
def list_spiking_cases() -> dict:
    """
    List the cases that are spiking right now (a sudden rise in complaints).

    Use this when the user asks which cases are spiking, surging, trending
    up, or need urgent attention. Each spiking case is returned with its
    spike statistics; use the other tools for details about a case.
    """
    try:
        cases = get_cases()

        history_by_case = {}

        for row in get_case_history_bulk([c["case_id"] for c in cases]):
            history_by_case.setdefault(row["case_id"], []).append(row)

        results = detect_spikes_bulk(cases, history_by_case)

        spiking = []

        for case in cases:
            result = results.get(case["case_id"]) or {}

            if not result.get("spike"):
                continue

            spiking.append({
                "case_id": case["case_id"],
                "representative_text": (case.get("representative_text") or "")[:200],
                "report_count": case.get("report_count"),
                "critical": bool(result.get("critical")),
                "current_window_count": result.get("current"),
                "z_score": result.get("z_score"),
                "window_start": result.get("window_start"),
            })

        spiking.sort(key=lambda s: (not s["critical"], -(s["z_score"] or 0)))

        if not spiking:
            return {
                "found": False,
                "spiking_cases": [],
                "message": "No cases are spiking right now."
            }

        return {
            "found": True,
            "spiking_count": len(spiking),
            "spiking_cases": spiking
        }

    except Exception as e:
        return {
            "found": False,
            "spiking_cases": [],
            "message": "Unable to check for spiking cases.",
            "error": str(e)
        }