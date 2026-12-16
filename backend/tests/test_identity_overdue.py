"""Identity verification overdue: the annotation and the context signal
(the early-filing ticket, 16 Dec 2026).

The shapes are the ones measured on the live register in the 710-company test
of 16 Dec 2026; the people are invented. Decisions pinned here: the signal is
``kind="context"`` and never a risk finding; an early 2025 confirmation
statement is a dated fact inside it and never a signal of its own; the due
date is the register's, and a due date of today is not overdue.
"""

from __future__ import annotations

from datetime import date

import pytest

from opencheck import identity_overdue
from opencheck import risk
from opencheck.bods import identity_verification as idv
from opencheck.bods import map_companies_house, validate_shape
from opencheck.bods.annotations import validate_all
from opencheck.bods.identity_verification import ANNOTATION_KEY, read_overdue
from opencheck.signal_tally import tally

from .test_ch_identity_verification import ACSP, DIRECT, _bundle, _officer, _psc

TODAY = date(2026, 12, 16)
OVERDUE = {"appointment_verification_statement_due_on": "2026-01-14"}
OVERDUE_PSC = {
    "appointment_verification_statement_date": "2026-03-01",
    "appointment_verification_statement_due_on": "2026-03-14",
}
NOT_YET_DUE = {"appointment_verification_statement_due_on": "2027-02-01"}
ACTIVE = {
    "company_name": "EXAMPLE LTD",
    "company_number": "04366849",
    "company_status": "active",
    "date_of_creation": "2018-12-14",
}


@pytest.fixture(autouse=True)
def _fixed_today(monkeypatch):
    monkeypatch.setattr(idv, "today", lambda: TODAY)


def _cs(made_up: str, filed: str) -> dict:
    return {
        "type": "CS01",
        "category": "confirmation-statement",
        "date": filed,
        "description_values": {"made_up_date": made_up},
    }


def _history(*items: dict, **extra) -> dict:
    payload = {
        "items": list(items),
        "total_count": len(items),
        "filing_history_status": "filing-history-available",
    }
    payload.update(extra)
    return payload


EARLY_HISTORY = _history(
    _cs("2025-11-10", "2025-11-11"),
    _cs("2024-12-13", "2024-12-20"),
    _cs("2023-12-13", "2023-12-15"),
)


def _company(officers, pscs=None, **extra) -> dict:
    return _bundle(officers, pscs, profile=dict(ACTIVE), **extra)


def _iv(stmt: dict) -> list[dict]:
    return [a[ANNOTATION_KEY] for a in stmt.get("annotations") or [] if ANNOTATION_KEY in a]


def _signals(bundle: dict) -> list[risk.RiskSignal]:
    bods = list(map_companies_house(bundle))
    return [
        s
        for s in risk.assess_bundle("companies_house", bundle, bods, hit_id="04366849")
        if s.code == risk.IDENTITY_VERIFICATION_OVERDUE
    ]


class TestReader:
    def test_due_date_passed_and_no_statement(self):
        assert read_overdue({"identity_verification_details": OVERDUE}) == "2026-01-14"

    def test_due_today_is_not_overdue(self):
        item = {"identity_verification_details": {"appointment_verification_statement_due_on": "2026-12-16"}}
        assert read_overdue(item) is None

    @pytest.mark.parametrize("details", [NOT_YET_DUE, ACSP, DIRECT, {}, None, "x"])
    def test_everything_else_is_not_overdue(self, details):
        assert read_overdue({"identity_verification_details": details}) is None

    def test_a_statement_in_place_wins_over_a_stale_due_date(self):
        assert read_overdue({"identity_verification_details": {**DIRECT, **OVERDUE}}) is None

    def test_a_removed_statement_with_a_past_due_date_is_overdue(self):
        details = {**OVERDUE, "appointment_verification_start_on": "2026-01-08",
                   "appointment_verification_end_on": "2026-06-01"}
        assert read_overdue({"identity_verification_details": details}) == "2026-01-14"

    def test_unreadable_due_date_is_not_overdue(self):
        item = {"identity_verification_details": {"appointment_verification_statement_due_on": "soon"}}
        assert read_overdue(item) is None


class TestAnnotations:
    def _stmts(self, **extra):
        return list(
            map_companies_house(
                _company(
                    [
                        _officer("LATE, Lee", "ofc-late", OVERDUE),
                        _officer("VERIFIED, Alex", "ofc-acsp", ACSP),
                        _officer("PENDING, Robin", "ofc-due", NOT_YET_DUE),
                    ],
                    [_psc("Mx Pat Late-Owner", "psc-late", OVERDUE_PSC)],
                    **extra,
                )
            )
        )

    def _people(self, stmts):
        return {
            s["recordDetails"]["names"][0]["fullName"]: s for s in stmts if s["recordType"] == "person"
        }

    def test_role_annotation_whole_object(self):
        stmts = self._stmts()
        late = self._people(stmts)["LATE, Lee"]
        rel = next(
            s for s in stmts
            if s["recordType"] == "relationship"
            and s["recordDetails"]["interestedParty"] == late["recordId"]
        )
        (annotation,) = [a for a in rel["annotations"] if ANNOTATION_KEY in a]
        assert annotation["statementPointerTarget"] == "/recordDetails/interestedParty"
        assert annotation["motivation"] == "commenting"
        assert annotation["description"] == (
            "Companies House records no identity verification statement for this role. "
            "The register gives 14 January 2026 as the date one was due."
        )
        assert annotation[ANNOTATION_KEY] == {
            "status": "overdue",
            "recordedBy": {
                "name": "Companies House",
                "uri": "https://www.gov.uk/government/organisations/companies-house",
            },
            "verificationStatementDueOn": "2026-01-14",
        }

    def test_person_annotation_whole_object(self):
        late = self._people(self._stmts())["LATE, Lee"]
        assert _iv(late) == [
            {
                "status": "overdue",
                "recordedBy": {
                    "name": "Companies House",
                    "uri": "https://www.gov.uk/government/organisations/companies-house",
                },
                "overdueRoles": 1,
                "earliestVerificationStatementDueOn": "2026-01-14",
            }
        ]

    def test_only_the_overdue_are_marked_overdue(self):
        people = self._people(self._stmts())
        assert [iv["status"] for iv in _iv(people["VERIFIED, Alex"])] == ["verified"]
        assert _iv(people["PENDING, Robin"]) == []
        assert [iv["status"] for iv in _iv(people["Mx Pat Late-Owner"])] == ["overdue"]

    @pytest.mark.parametrize("status", ["dissolved", "liquidation", None])
    def test_a_company_that_is_not_active_marks_nobody(self, status):
        profile = dict(ACTIVE, company_status=status)
        stmts = list(
            map_companies_house(_bundle([_officer("LATE, Lee", "ofc-late", OVERDUE)], profile=profile))
        )
        assert all(_iv(s) == [] for s in stmts)

    def test_ceased_psc_is_not_overdue(self):
        stmts = list(
            map_companies_house(
                _company([], [_psc("Mx Pat Late-Owner", "psc-late", OVERDUE_PSC, ceased_on="2026-05-01")])
            )
        )
        assert all(_iv(s) == [] for s in stmts)

    def test_output_is_valid_bods(self):
        stmts = self._stmts()
        assert validate_shape(stmts) == []
        assert validate_all(stmts) == []


class TestAppointments:
    def test_overdue_role_beside_a_verified_one(self):
        bundle = {
            "officer_id": "ofc-two",
            "appointments": {
                "name": "Example PERSON",
                "items": [
                    {
                        "appointed_to": {"company_name": "A LTD", "company_number": "00000001",
                                         "company_status": "active"},
                        "officer_role": "director",
                        "appointed_on": "2022-07-20",
                        "identity_verification_details": ACSP,
                    },
                    {
                        "appointed_to": {"company_name": "B LTD", "company_number": "00000002",
                                         "company_status": "active"},
                        "officer_role": "director",
                        "appointed_on": "2021-01-01",
                        "identity_verification_details": OVERDUE,
                    },
                    {
                        "appointed_to": {"company_name": "C LTD", "company_number": "00000003",
                                         "company_status": "dissolved"},
                        "officer_role": "director",
                        "appointed_on": "2019-01-01",
                        "identity_verification_details": OVERDUE,
                    },
                ],
            },
        }
        stmts = list(map_companies_house(bundle))
        (person,) = [s for s in stmts if s["recordType"] == "person"]
        by_status = {iv["status"]: iv for iv in _iv(person)}
        assert set(by_status) == {"verified", "overdue"}
        assert by_status["overdue"]["overdueRoles"] == 1


class TestSignal:
    def test_context_signal_names_the_people_and_the_due_date(self):
        bundle = _company(
            [_officer("LATE, Lee", "ofc-late", OVERDUE), _officer("VERIFIED, Alex", "ofc-acsp", ACSP)],
            [_psc("Mx Pat Late-Owner", "psc-late", OVERDUE_PSC)],
        )
        (signal,) = _signals(bundle)
        assert signal.kind == "context"
        assert signal.confidence == "high"
        assert signal.source_id == "companies_house"
        assert signal.summary == (
            "Companies House records no identity verification statement for 1 current officer "
            "(LATE, Lee) and 1 current person with significant control (Mx Pat Late-Owner) of "
            "this company. The register's due dates have passed; the earliest was 14 January 2026."
        )
        matches = signal.evidence["matches"]
        assert [(m["name"], m["role"], m["due_on"]) for m in matches] == [
            ("LATE, Lee", "officer", "2026-01-14"),
            ("Mx Pat Late-Owner", "psc", "2026-03-14"),
        ]
        people = {s["statementId"] for s in map_companies_house(bundle) if s["recordType"] == "person"}
        assert {m["statement_id"] for m in matches} <= people
        assert signal.evidence["overdue_roles"] == 2
        assert "early_filing" not in signal.evidence

    def test_a_ceased_psc_and_a_resigned_director_are_never_named(self):
        # Company 11702747 as it stood on 16 Dec 2026: one man left as PSC and
        # director in October 2025; the other is verified as PSC and has no
        # statement on his directorship. Only the current director is named.
        bundle = _company(
            [
                _officer("STAYED, Sam", "ofc-stayed", OVERDUE),
                _officer("LEFT, Lou", "ofc-left", OVERDUE, resigned_on="2025-10-28"),
            ],
            [
                _psc("Mr Sam Stayed", "psc-stayed", ACSP),
                _psc("Lou Left", "psc-left", OVERDUE_PSC, ceased_on="2025-10-28"),
            ],
        )
        (signal,) = _signals(bundle)
        assert [m["name"] for m in signal.evidence["matches"]] == ["STAYED, Sam"]
        assert "Left" not in signal.summary and "LEFT" not in signal.summary
        assert "1 current officer (STAYED, Sam)" in signal.summary

    def test_a_closed_relationship_never_reaches_the_signal(self):
        # The second hold of the rule: even if a closed relationship carried
        # the annotation, the signal would not read it.
        bundle = _company([_officer("LATE, Lee", "ofc-late", OVERDUE)])
        bods = list(map_companies_house(bundle))
        for stmt in bods:
            if stmt["recordType"] == "relationship":
                stmt["recordStatus"] = "closed"
        assert identity_overdue.overdue_roles(bundle, bods) == []
        for stmt in bods:
            if stmt["recordType"] == "relationship":
                stmt["recordStatus"] = "new"
                for interest in stmt["recordDetails"]["interests"]:
                    interest["endDate"] = "2025-10-28"
        assert identity_overdue.overdue_roles(bundle, bods) == []

    def test_many_people_are_named_up_to_three(self):
        bundle = _company([_officer(f"LATE, {n}", f"ofc-{n}", OVERDUE) for n in "ABCDE"])
        (signal,) = _signals(bundle)
        assert "5 current officers (LATE, A, LATE, B, LATE, C, 2 more)" in signal.summary

    def test_never_counted_as_risk(self):
        (signal,) = _signals(_company([_officer("LATE, Lee", "ofc-late", OVERDUE)]))
        counted = tally([signal.to_dict()])
        assert counted.risk == 0
        assert counted.context == 1

    def test_nothing_overdue_no_signal_even_with_an_early_filing(self):
        bundle = _company(
            [_officer("VERIFIED, Alex", "ofc-acsp", ACSP), _officer("PENDING, Robin", "ofc-due", NOT_YET_DUE)],
            filing_history=EARLY_HISTORY,
        )
        assert identity_overdue.early_filing(bundle) is not None
        assert _signals(bundle) == []

    def test_early_filing_is_a_dated_fact_inside_the_signal(self):
        bundle = _company([_officer("LATE, Lee", "ofc-late", OVERDUE)], filing_history=EARLY_HISTORY)
        (signal,) = _signals(bundle)
        assert signal.kind == "context"
        assert signal.evidence["early_filing"] == {
            "made_up_to": "2025-11-10",
            "filed_on": "2025-11-11",
            "expected_made_up_to": "2025-12-13",
            "days_early": 33,
        }
        assert signal.summary.endswith(
            "The company's 2025 confirmation statement was made up to 10 November 2025, "
            "33 days before the expected 13 December 2025 and before identity verification "
            "became mandatory on 18 November 2025, which moved its directors' deadline to "
            "the following statement. Filing early is lawful."
        )

    def test_another_source_never_fires_it(self):
        bundle = _company([_officer("LATE, Lee", "ofc-late", OVERDUE)])
        bods = list(map_companies_house(bundle))
        codes = {s.code for s in risk.assess_bundle("opencorporates", bundle, bods)}
        assert risk.IDENTITY_VERIFICATION_OVERDUE not in codes


class TestEarlyFiling:
    def _raw(self, *items, **extra):
        return {"profile": dict(ACTIVE), "filing_history": _history(*items, **extra)}

    def test_on_time_statement_is_not_early(self):
        raw = self._raw(_cs("2025-12-13", "2025-12-15"), _cs("2024-12-13", "2024-12-20"))
        assert identity_overdue.early_filing(raw) is None

    def test_a_day_early_is_the_ordinary_cycle(self):
        raw = self._raw(_cs("2025-11-16", "2025-11-16"), _cs("2024-11-17", "2024-11-20"))
        assert identity_overdue.early_filing(raw) is None

    def test_early_but_expected_before_the_regime_began(self):
        # Expected 1 November 2025: bringing it forward moved no deadline.
        raw = self._raw(_cs("2025-09-01", "2025-09-02"), _cs("2024-11-01", "2024-11-03"))
        assert identity_overdue.early_filing(raw) is None

    def test_made_up_early_but_filed_after_the_regime_began(self):
        raw = self._raw(_cs("2025-11-10", "2025-11-20"), _cs("2024-12-13", "2024-12-20"))
        assert identity_overdue.early_filing(raw) is None

    def test_first_statement_is_measured_from_incorporation(self):
        raw = {
            "profile": dict(ACTIVE, date_of_creation="2025-02-10"),
            "filing_history": _history(_cs("2025-10-01", "2025-10-01")),
        }
        assert identity_overdue.early_filing(raw) == {
            "made_up_to": "2025-10-01",
            "filed_on": "2025-10-01",
            "expected_made_up_to": "2026-02-09",
            "days_early": 131,
        }

    def test_an_incomplete_history_claims_nothing(self):
        raw = self._raw(
            _cs("2025-11-10", "2025-11-11"), _cs("2024-12-13", "2024-12-20"), total_count=40
        )
        assert identity_overdue.early_filing(raw) is None

    def test_no_history_claims_nothing(self):
        assert identity_overdue.early_filing({"profile": dict(ACTIVE)}) is None
