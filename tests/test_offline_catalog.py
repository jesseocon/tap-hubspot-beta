"""discover_offline: --discover without calling HubSpot, and properties_object naming the object
whose properties are a stream's columns (a reader lists them per account)."""

from unittest import mock

import requests

from fake_hubspot import base_config
from tap_hubspot_beta.tap import Taphubspot


def offline_catalog(tmp_path):
    config = base_config(tmp_path, discover_offline=True, discover_custom_objects=True,
                         access_token=None, expires_in=None, refresh_token="never-used")
    with mock.patch.object(requests.Session, "send", side_effect=AssertionError("called HubSpot")), \
            mock.patch.object(requests, "request", side_effect=AssertionError("called HubSpot")):
        return Taphubspot(config=config).catalog_dict


def objects(catalog):
    return {s["tap_stream_id"]: m["metadata"]["properties_object"]
            for s in catalog["streams"] for m in s["metadata"] if "properties_object" in m.get("metadata", {})}


def test_an_offline_catalog_calls_nothing_and_names_each_property_backed_object(tmp_path):
    catalog = offline_catalog(tmp_path)
    found = objects(catalog)
    assert found["contacts"] == "contacts" and found["deals"] == "deals" and found["lineitems"] == "line_items"
    assert found["tickets"] == "tickets" and found["leads"] == "leads"
    by_name = {s["tap_stream_id"]: s for s in catalog["streams"]}
    # A property-backed stream has only its own columns offline.
    assert {"id", "createdAt", "updatedAt"} <= set(by_name["contacts"]["schema"]["properties"])
    assert "email" not in by_name["contacts"]["schema"]["properties"]
    # Fixed-schema streams keep their columns and name no object, properties_url or not.
    for fixed in ("owners", "engagements", "form_submissions", "communications"):
        assert fixed not in found
        assert by_name[fixed]["schema"]["properties"]


def test_every_property_backed_stream_class_is_found_without_a_list(tmp_path):
    """A stream class built from properties (hubspotStream.schema) names its object; the reader
    needs no list of streams, so one the tap adds is found too."""
    from tap_hubspot_beta.streams import ObjectSearchV3

    class WidgetsStream(ObjectSearchV3):
        name = "widgets"
        path = "crm/v3/objects/widgets/search"
        properties_url = "crm/v3/properties/widgets"
        primary_keys = ["id"]

    tap = Taphubspot(config=base_config(tmp_path, discover_offline=True))
    assert WidgetsStream(tap=tap).properties_object == "widgets"
