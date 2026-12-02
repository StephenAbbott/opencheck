// OpenCheck — CAC BOR browser harvest (see scripts/build_cac_nigeria_index.py, "import").
// Paste into the browser console on https://bor.cac.gov.ng/. Reads each company's public
// PSC list, one a second, keeps only the allowlisted fields (no email, phone, date of birth,
// ID number or address) and saves a JSON file. The register refuses non-browser clients
// (403) since Sept 2026. IDS are the companyId of each RC in opencheck/data/cac_nigeria_raw.json;
// to retry the companies that failed, cut IDS down to them and raise the delay.
(async () => {
  const IDS = {"208767": 372688, "771": 166934, "1755118": 6668924, "248514": 2062627, "150224": 314856, "395010": 553630, "1193879": 2316159, "6540": 172082, "613748": 695144, "174370": 338479, "1843987": 7622611, "824838": 2063040, "2457": 168206, "916455": 1170190, "6290": 171833, "2979": 168720, "398557": 557111, "113": 166641, "30894": 196162, "1515696": 4902701, "2019": 167835, "948892": 1226444, "302804": 464597, "1193157": 2314416, "702207": 831681, "672639": 780133, "611238": 706644, "121777": 286585, "399339": 557883, "7020": 172556};
  const PSC = ["id", "surname", "firstname", "otherName", "nationality", "status", "dateOfAppointment", "dateOfPsc", "governingLaw", "register", "jurisdiction", "taxResidencyJurisdiction", "pscHoldsSharesOrInterest", "pscHoldsSharesOrInterestPercentageDirectly", "pscHoldsSharesOrInterestPercentageIndirectly", "pscVotingRights", "pscVotingRightsPercentageDirectly", "pscVotingRightsPercentageIndirectly", "pscRightToAppoint", "pscSignificantInfluence", "pscExerciseSignificantInfluence", "isPep", "stateOwnedEnterprise", "isSoePlc"];
  const CO = ["companyId", "approvedName", "rcNumber", "status", "statusCode", "registrationDate", "pscCount"];
  const pick = (o, ks) => Object.fromEntries(ks.map(k => [k, o?.[k] ?? null]));
  const out = { harvested: new Date().toISOString().slice(0, 10), companies: {}, errors: {} };
  for (const [rc, id] of Object.entries(IDS)) {
    try {
      const r = await fetch(`https://borapp.cac.gov.ng/api/v1/bor/companies/${id}/psc`, { headers: { Accept: 'application/json' } });
      if (!r.ok) { out.errors[rc] = r.status; }
      else { const j = await r.json(); out.companies[rc] = { company: pick(j, CO), pscs: (j.pscList || []).map(p => pick(p, PSC)) }; }
    } catch (e) { out.errors[rc] = String(e); }
    console.log(rc, out.errors[rc] ?? (out.companies[rc].pscs.length + ' rows'));
    await new Promise(res => setTimeout(res, 1000));
  }
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([JSON.stringify(out, null, 1)], { type: 'application/json' }));
  a.download = 'cac-bor-harvest.json'; a.click();
  console.log('Done:', Object.keys(out.companies).length, 'companies,', Object.keys(out.errors).length, 'errors');
})();
