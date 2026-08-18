"""
Project 1 (NHS Healthcare Variant) - Patient Visit Data Generator
-------------------------------------------------------------------
This script generates mock NHS patient visit logs across 4 formats:
- JSON (.json)  [Modern FHIR API format]
- CSV (.csv)    [GP Surgery export format]
- XML (.xml)    [Legacy Hospital PAS system format]
- YAML (.yml)   [Triage Config format]
"""

import os
import json
import random
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
import yaml

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
DEPARTMENTS = ["A&E", "Cardiology", "Pediatrics", "Orthopedics", "Oncology", "General_Surgery"]
NHS_TRUSTS = [
    ("trust-001", "Barts Health NHS Trust", "London"),
    ("trust-002", "Manchester University NHS Foundation", "Manchester"),
    ("trust-003", "University Hospitals Birmingham", "Birmingham"),
    ("trust-004", "NHS Greater Glasgow and Clyde", "Glasgow"),
    ("trust-005", "Leeds Teaching Hospitals NHS Trust", "Leeds"),
    ("trust-006", "University Hospitals Bristol", "Bristol"),
]


def generate_single_patient_visit():
    """Generates 1 random NHS patient visit record."""
    trust_id, trust_name, region = random.choice(NHS_TRUSTS)
    random_minutes = random.randint(0, 1440)
    visit_time = datetime.utcnow() - timedelta(minutes=random_minutes)

    return {
        "visit_id": f"vst-{uuid.uuid4().hex[:8]}",
        "timestamp": visit_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "patient_id": f"nhs-{random.randint(100000000, 999999999)}",
        "trust_id": trust_id,
        "nhs_trust": trust_name,
        "department": random.choice(DEPARTMENTS),
        "waiting_time_minutes": random.randint(10, 360),
        "admission_flag": random.choice([0, 1]),
        "region": region,
    }


def save_as_json(records, filepath):
    with open(filepath, "w") as f:
        json.dump(records, f, indent=2)
    print(f"✅ Generated NHS FHIR JSON batch: {filepath} ({len(records)} records)")


def save_as_csv(records, filepath):
    headers = list(records[0].keys())
    with open(filepath, "w") as f:
        f.write(",".join(headers) + "\n")
        for rec in records:
            row = [str(rec[h]) for h in headers]
            f.write(",".join(row) + "\n")
    print(f"✅ Generated NHS GP CSV batch:   {filepath} ({len(records)} records)")


def save_as_xml(records, filepath):
    root = ET.Element("patient_visits")
    for rec in records:
        vst_elem = ET.SubElement(root, "visit")
        for key, val in rec.items():
            child = ET.SubElement(vst_elem, key)
            child.text = str(val)
    tree = ET.ElementTree(root)
    ET.indent(tree, space="  ")
    tree.write(filepath, encoding="utf-8", xml_declaration=True)
    print(f"✅ Generated NHS Hospital XML:   {filepath} ({len(records)} records)")


def save_as_yaml(records, filepath):
    with open(filepath, "w") as f:
        yaml.dump({"visits": records}, f, default_flow_style=False)
    print(f"✅ Generated NHS Triage YAML:    {filepath} ({len(records)} records)")


def main(records_per_file=250):
    os.makedirs(DATA_DIR, exist_ok=True)
    print(f"🚀 Starting NHS Patient Data Generation in target: {os.path.abspath(DATA_DIR)}\n")

    json_recs = [generate_single_patient_visit() for _ in range(records_per_file)]
    save_as_json(json_recs, os.path.join(DATA_DIR, "patient_visits_batch1.json"))

    csv_recs = [generate_single_patient_visit() for _ in range(records_per_file)]
    save_as_csv(csv_recs, os.path.join(DATA_DIR, "patient_visits_batch2.csv"))

    xml_recs = [generate_single_patient_visit() for _ in range(records_per_file)]
    save_as_xml(xml_recs, os.path.join(DATA_DIR, "patient_visits_batch3.xml"))

    yml_recs = [generate_single_patient_visit() for _ in range(records_per_file)]
    save_as_yaml(yml_recs, os.path.join(DATA_DIR, "patient_visits_batch4.yml"))

    print("\n🎉 Multi-format NHS raw data generation complete!")


if __name__ == "__main__":
    main()
