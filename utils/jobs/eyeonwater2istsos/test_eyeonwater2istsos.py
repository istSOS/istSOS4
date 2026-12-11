"""Self-check: python test_eyeonwater2istsos.py (or pytest)."""

import requests
from eyeonwater2istsos import post_eyeonwater_to_istsos4

OBS = [
    {
        "id": 11,
        "user": {"user_n_code": "u9", "nickname": "Jo"},
        "device": {"device_model": "Pixel"},
        "lat": 46.1,
        "lon": 8.9,
        "image": {"date_photo": "2026-06-01T10:00:00Z"},
        "water": {"fu_value": 7, "p_ph": 7.5, "sd_depth": None, "other": 1},
    }
]


class FakeClient:
    """In-memory istSOS4: `field eq 'value'` filters, 409 on a repeated observation."""

    def __init__(self):
        self.rows, self.posts = {}, []

    def iter_list(self, entity, filter=None, top=None):
        field, value = filter.split(" eq ", 1)
        value = value.strip("'").replace("''", "'")
        rows = self.rows.get(entity.ENDPOINT, [])
        return (row for row in rows if row.serialize().get(field) == value)

    def post(self, entity, commit_message=None):
        rows = self.rows.setdefault(entity.ENDPOINT, [])
        payload = entity.serialize()
        if entity.ENDPOINT == "/Observations" and any(
            row.serialize() == payload for row in rows
        ):
            response = requests.Response()
            response.status_code = 409
            raise requests.HTTPError("409 Conflict", response=response)
        self.posts.append(entity.ENDPOINT)
        entity.iot_id = len(self.posts)
        rows.append(entity)


def test_rerun_reuses_entities_and_skips_duplicates():
    client = FakeClient()
    first = post_eyeonwater_to_istsos4(
        OBS, client, thing_name="eow", network_name="eow"
    )
    assert [row["key"] for row in first] == ["fu_value", "p_ph"]
    assert client.posts.count("/Observations") == 2

    posts_before = len(client.posts)
    again = post_eyeonwater_to_istsos4(
        OBS, client, thing_name="eow", network_name="eow"
    )
    assert again == []
    assert len(client.posts) == posts_before


def test_each_contributor_owns_its_datastreams():
    """Same quantity at the same time from two users: one Datastream each, shared ObservedProperty."""
    other = dict(OBS[0], id=12, user={"user_n_code": "u7", "nickname": "Al"})
    client = FakeClient()
    posted = post_eyeonwater_to_istsos4(
        [OBS[0], other], client, thing_name="eow", network_name="eow"
    )
    assert len(posted) == 4
    assert len({row["datastream_id"] for row in posted}) == 4
    assert len({row["party_id"] for row in posted}) == 2
    assert client.posts.count("/ObservedProperties") == 2
    names = {ds.name for ds in client.rows["/Datastreams"]}
    assert "EyeOnWaterDatastream_u9_p_ph" in names
    assert "EyeOnWaterDatastream_u7_p_ph" in names


def test_photo_group_and_image_relation():
    """One ObservationGroup per photo holding its observations, one Relation to the image."""
    url = "http://eyeonwater.org/media/eyeonwater_upload/38785.png"
    obs = dict(
        OBS[0], image={"date_photo": "2026-06-01T10:00:00Z", "image": url}
    )
    client = FakeClient()
    posted = post_eyeonwater_to_istsos4(
        [obs], client, thing_name="eow", network_name="eow"
    )
    post_eyeonwater_to_istsos4(
        [obs], client, thing_name="eow", network_name="eow"
    )

    (group,) = client.rows["/ObservationGroups"]
    assert group.name == "EyeOnWater_photo_38785"
    assert {row["observation_group_id"] for row in posted} == {group.iot_id}
    assert all(
        o.serialize()["ObservationGroups"] == [{"@iot.id": group.iot_id}]
        for o in client.rows["/Observations"]
    )
    (relation,) = client.rows["/Relations"]
    assert relation.serialize()["externalResource"] == url
    assert relation.serialize()["Subject"] == {
        "@iot.id": posted[0]["observation_id"]
    }


def test_datastreams_get_license_and_campaign():
    client = FakeClient()
    post_eyeonwater_to_istsos4(
        OBS, client, thing_name="eow", network_name="eow"
    )
    post_eyeonwater_to_istsos4(
        OBS, client, thing_name="eow", network_name="eow"
    )

    (lic,) = client.rows["/Licenses"]
    (campaign,) = client.rows["/Campaigns"]
    assert campaign.serialize()["License"] == {"@iot.id": lic.iot_id}
    for ds in client.rows["/Datastreams"]:
        assert ds.serialize()["License"] == {"@iot.id": lic.iot_id}
        assert ds.serialize()["Campaigns"] == [{"@iot.id": campaign.iot_id}]
    for group in client.rows["/ObservationGroups"]:
        assert group.serialize()["Campaigns"] == [{"@iot.id": campaign.iot_id}]


if __name__ == "__main__":
    test_rerun_reuses_entities_and_skips_duplicates()
    test_each_contributor_owns_its_datastreams()
    test_photo_group_and_image_relation()
    test_datastreams_get_license_and_campaign()
    print("ok")
