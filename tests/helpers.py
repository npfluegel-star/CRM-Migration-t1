"""Shared assertions/projections for the acceptance tests."""

from __future__ import annotations


def target_raw_dump(target_crm) -> dict:
    """Every target row keyed by id; used for exact before/after diffing."""
    out = {}
    for row in target_crm.list_accounts():
        out[("account", row["id"])] = tuple(sorted(row.items()))
    for row in target_crm.list_contacts():
        out[("contact", row["id"])] = tuple(sorted(row.items()))
    for row in target_crm.list_opportunities():
        out[("opportunity", row["id"])] = tuple(sorted(row.items()))
    return out


def target_projection(target_crm) -> dict:
    """Natural-key projection of the target, independent of the UUIDs the
    target assigned — lets two separately-migrated targets be compared."""
    accounts = {row["id"]: row for row in target_crm.list_accounts()}
    contacts = {row["id"]: row for row in target_crm.list_contacts()}

    def account_name(account_id):
        return accounts[account_id]["company_name"] if account_id else None

    def contact_email(contact_id):
        return contacts[contact_id]["email_address"] if contact_id else None

    proj_accounts = {
        row["company_name"]: (row["domain"], row["vertical"], contact_email(row["primary_contact_id"]))
        for row in accounts.values()
    }
    proj_contacts = {
        row["email_address"]: (row["name"], account_name(row["account_id"]))
        for row in contacts.values()
    }
    proj_opps = {
        row["name"]: (row["value_usd"], row["status"], account_name(row["account_id"]))
        for row in target_crm.list_opportunities()
    }
    assert len(proj_accounts) == len(accounts)
    assert len(proj_contacts) == len(contacts)
    return {"accounts": proj_accounts, "contacts": proj_contacts, "opportunities": proj_opps}
