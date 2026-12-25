"""Pseudonymised vocabularies. All values are invented."""
SEGMENTS = ["Global Strategic", "Enterprise", "Mid-Market", "Emerging", "Public Sector"]
INDUSTRIES = ["Banking", "Insurance", "Asset Mgmt", "Energy", "Healthcare", "Technology",
              "Retail", "Manufacturing", "Telecom", "Real Estate", "Government", "Media"]
JURISDICTIONS = ["US", "CA", "MX", "BR", "AR", "CL", "CO", "PE"]
SERVICE_LINES = ["Audit", "Assurance-Advisory", "Regulatory Reporting", "Forensic", "Climate Assurance"]
RANKS = ["Staff", "Senior", "Manager", "Senior Manager", "Director", "Partner"]
RANK_RATE = {"Staff": 120, "Senior": 165, "Manager": 230, "Senior Manager": 290, "Director": 360, "Partner": 520}
OFFICES = [f"OFC-{c}" for c in ["NYC", "CHI", "ATL", "DAL", "SFO", "TOR", "MEX", "SAO", "BOG", "SCL",
                                 "LAX", "BOS", "SEA", "MIA", "DEN", "MTL", "BUE", "LIM", "HOU", "PHL"]]
REGIONS = {"US": "amer", "CA": "amer", "MX": "amer", "BR": "amer", "AR": "amer", "CL": "amer", "CO": "amer", "PE": "amer"}
STATUSES = ["PROPOSED", "PLANNING", "FIELDWORK", "REVIEW", "ISSUED", "ARCHIVED"]
TIERS_REGULATED = ["TIER_A", "TIER_B", "TIER_C"]
BILLING_CATEGORIES = ["Fixed", "T&M", "Capped", "Retainer"]
FIRST = ["Avery", "Blake", "Casey", "Devon", "Emery", "Finley", "Harper", "Jordan", "Kai", "Logan",
         "Morgan", "Noel", "Parker", "Quinn", "Reese", "Rowan", "Sage", "Taylor", "Wren", "Zion"]
LAST = ["Ashdown", "Brightwater", "Calloway", "Dunmore", "Ellery", "Fairbourne", "Glenholm", "Hartwell",
        "Ivers", "Kestrel", "Lowther", "Marlow", "Northam", "Oakridge", "Penhallow", "Quarry",
        "Ravensworth", "Stanmere", "Thornbury", "Westerly"]
COMPANY_PREFIX = ["Apex", "Borealis", "Cobalt", "Driftwood", "Ember", "Fjord", "Granite", "Helix",
                  "Ironbark", "Juniper", "Kinetic", "Lattice", "Meridian", "Nimbus", "Obsidian",
                  "Pinnacle", "Quartz", "Redwood", "Solstice", "Tidewater", "Umber", "Vantage", "Willow", "Zephyr"]
COMPANY_SUFFIX = ["Holdings", "Group", "Capital", "Industries", "Partners", "Systems", "Energy", "Health",
                  "Financial", "Logistics", "Labs", "Mutual"]
