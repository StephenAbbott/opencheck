import { describe, expect, it } from "vitest";
import {
  documentDate,
  documentLabel,
  documentMeta,
  documentsCutNote,
  documentsOf,
  type RegisterDocument,
} from "./registerDocuments";

const ACCOUNTS: RegisterDocument = {
  title: "Accounts made up to 2024-12-31 (AA)",
  kind: "accounts",
  date: "2025-03-12",
  url: "https://find-and-update.company-information.service.gov.uk/company/04366849/filing-history/MzQ1/document?format=pdf&download=0",
  access: "open",
  format: "pdf",
};

describe("register documents", () => {
  it("says the kind and the day, in words", () => {
    expect(documentMeta(ACCOUNTS)).toBe("Accounts · 12 Mar 2025");
    expect(documentMeta({ ...ACCOUNTS, date: null })).toBe("Accounts");
    expect(documentDate(null)).toBeNull();
  });

  it("rewords an ISO day inside the title and names the format", () => {
    expect(documentLabel(ACCOUNTS)).toBe("Accounts made up to 31 Dec 2024 (AA) (PDF)");
    expect(documentLabel({ ...ACCOUNTS, format: null })).toBe("Accounts made up to 31 Dec 2024 (AA)");
  });

  it("keeps https links only, and says when the list was cut", () => {
    const hit = { documents: [ACCOUNTS, { ...ACCOUNTS, url: "http://example.com/x" }], documents_total: 14 };
    expect(documentsOf(hit)).toEqual([ACCOUNTS]);
    expect(documentsCutNote(hit)).toBe("The 1 most recent of 14 documents.");
    expect(documentsCutNote({ documents: [ACCOUNTS], documents_total: 1 })).toBeNull();
    expect(documentsOf({})).toEqual([]);
  });
});
