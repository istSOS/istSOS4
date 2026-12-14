import argparse
import json
import os
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from istsos4_client import (
    Client,
    Datastream,
    Location,
    Network,
    ObservedProperty,
    Sensor,
    Thing,
)
from observations import import_observations

UOM_MAPPING = {
    # Electrical
    "V": "Voltage",
    "mV": "Millivolt",
    "mA": "Milliampere",
    "mAh": "Milliampere hour",
    # Temperature
    "°C": "Celsius degree",
    # Length and level
    "mm": "Millimeter",
    "m": "Meter",
    "m asl": "Meter above sea level",
    # Angle
    "°": "Degree",
    # Speed and acceleration
    "m/s": "Meter per second",
    "m/s²": "Meter per second squared",
    # Discharge
    "m³/s": "Cubic meter per second",
    "l/s": "Liter per second",
    # Pressure
    "mbar": "Millibar",
    "hPa": "Hectopascal",
    "kPa": "Kilopascal",
    # Mass and concentration
    "g": "Gram",
    "mg/L": "Milligram per liter",
    "μg/L": "Microgram per liter",
    "ppm": "Parts per million",
    # Conductivity
    "mS/cm": "Millisiemens per centimeter",
    "μS/cm": "Microsiemens per centimeter",
    # Radiation
    "W/m²": "Watt per square meter",
    "μmol/m²/s": "Micromole per square meter per second",
    # Turbidity and fluorescence
    "NTU": "Nephelometric turbidity unit",
    "RFU": "Relative fluorescence unit",
    "RFUB": "Relative fluorescence unit (blue-green algae)",
    # Ratios
    "%": "Percentage",
    "-": "Dimensionless",
}


def normalize_header(value):
    if pd.isna(value):
        return None

    key = str(value).strip().lower()
    if not key:
        return None

    key = re.sub(r"\(.*?\)", "", key)
    key = re.sub(r"[^0-9a-z]+", "_", key)
    return key.strip("_") or None


def clean_value(value):
    if pd.isna(value):
        return None

    if isinstance(value, str):
        value = value.strip()
        return value or None

    return value


def parse_json_value(value, default=None):
    value = clean_value(value)
    if value is None:
        return None if default is None else default

    if isinstance(value, (dict, list)):
        return value

    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return None if default is None else default


def parse_definition(value):
    value = clean_value(value)
    if value is None:
        return None

    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return value


def parse_coordinates(value):
    coordinates = clean_value(value)
    if coordinates is None:
        return None

    if isinstance(coordinates, (list, tuple)):
        return [to_number(item) for item in coordinates[:2]]

    text = str(coordinates)
    if text.upper().startswith("POINT"):
        matches = re.findall(r"[-+]?\d*\.?\d+", text)
        if len(matches) >= 2:
            return [to_number(matches[0]), to_number(matches[1])]

    return [to_number(part.strip()) for part in text.split(",")[:2]]


def to_number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return value


def split_values(value):
    value = clean_value(value)
    if value is None:
        return []

    return [part.strip() for part in str(value).split(",") if part.strip()]


def get_list_value(values, index, default=None):
    if not values:
        return default

    if index < len(values):
        return values[index]

    return values[-1]


def build_column_names(config_df):
    header_row_2 = config_df.iloc[1]
    header_row_3 = config_df.iloc[2]

    column_names = []
    for idx in range(config_df.shape[1]):
        header_name = normalize_header(header_row_3.iloc[idx])
        if header_name is None:
            header_name = normalize_header(header_row_2.iloc[idx])
        if header_name is None:
            header_name = f"column_{idx}"
        if header_name in column_names:
            header_name = f"{header_name}_{idx}"
        column_names.append(header_name)

    return column_names


def read_configuration(xlsx_path, sheet_name):
    config_df = pd.read_excel(xlsx_path, sheet_name=sheet_name, header=None)
    column_names = build_column_names(config_df)

    df = config_df.iloc[3:].copy()
    df.columns = column_names
    df = df.dropna(how="all")
    df["_source_row"] = df.index + 1

    things = df.to_dict("records")

    return things


def require_field(procedure, key):
    value = clean_value(procedure.get(key))
    if value is None:
        row = procedure.get("_source_row", "?")
        raise ValueError(f"Missing required field '{key}' in Excel row {row}.")
    return value


def build_location_geojson(procedure):
    coordinates = parse_coordinates(
        require_field(procedure, "location_coordinates")
    )
    epsg = clean_value(procedure.get("location_epsg"))
    if epsg is None:
        epsg = os.getenv("EPSG", "4326")

    try:
        epsg = int(float(epsg))
    except (TypeError, ValueError):
        pass

    return {
        "type": "Point",
        "coordinates": coordinates,
        "crs": {
            "type": "name",
            "properties": {
                "name": f"EPSG:{epsg}",
            },
        },
    }


def get_or_create(client, entity, commit_message):
    """Reuse the entity with the same name, else create it. Returns its id."""
    kind = type(entity).__name__
    name = entity.name.replace("'", "''")
    found = next(
        client.iter_list(type(entity), filter=f"name eq '{name}'", top=1), None
    )
    if found:
        print(f"{kind} {entity.name} already exists!")
        return found.iot_id

    client.post(
        entity, commit_message=f"{commit_message}, {kind} {entity.name}"
    )
    print(f"{kind} {entity.name} successfully created!")
    return entity.iot_id


def create_entities(procedure, client, commit_message, networks=True):
    procedure = {key: clean_value(value) for key, value in procedure.items()}
    if not any(value is not None for value in procedure.values()):
        return

    location = Location(
        name=require_field(procedure, "location_name"),
        description=procedure.get("location_description") or "",
        location=build_location_geojson(procedure),
        encoding_type="application/json",
    )
    location_id = get_or_create(client, location, commit_message)

    thing = Thing(
        name=require_field(procedure, "thing_name"),
        description=procedure.get("thing_description") or "",
        properties=parse_json_value(
            procedure.get("thing_properties"), default=None
        ),
        locations=[location_id],
    )
    thing_id = get_or_create(client, thing, commit_message)

    sensor_metadata = procedure.get("sensor_metadata")
    model_number = procedure.get("model_number")
    if sensor_metadata is None and model_number is not None:
        sensor_metadata = f"http://example.org/{model_number}.pdf"

    sensor_properties = {
        "modelNumber": model_number,
        "brand": procedure.get("brand"),
        "type": procedure.get("type"),
        "serialNumber": procedure.get("serial_number"),
        "transmissionSerialNumber": procedure.get(
            "transmission_serial_number"
        ),
        "cableLength": procedure.get("cable_length"),
    }
    sensor_properties = {
        key: value
        for key, value in sensor_properties.items()
        if value is not None
    }

    sensor = Sensor(
        name=require_field(procedure, "sensor_name"),
        description=procedure.get("sensor_description") or "",
        metadata=sensor_metadata,
        encoding_type=procedure.get("sensor_encoding_type")
        or "application/pdf",
        properties=sensor_properties,
    )
    sensor_id = get_or_create(client, sensor, commit_message)

    observed_property_names = split_values(
        require_field(procedure, "observed_property_name")
    )
    observed_property_descriptions = split_values(
        procedure.get("observed_property_description")
    )
    observed_property_definitions = split_values(
        require_field(procedure, "observed_property_definition")
    )
    observed_property_properties = parse_json_value(
        procedure.get("observed_property_properties"), default=None
    )

    datastream_names = split_values(procedure.get("datastream_name"))
    datastream_descriptions = split_values(
        procedure.get("datastream_description")
    )
    uoms = split_values(procedure.get("datastream_uom"))

    observed_property_ids = []
    for index, op_name in enumerate(observed_property_names):
        observed_property = ObservedProperty(
            name=op_name,
            description=get_list_value(
                observed_property_descriptions, index, op_name
            ),
            definition=parse_definition(
                get_list_value(observed_property_definitions, index)
            ),
            properties=observed_property_properties,
        )
        op_id = get_or_create(client, observed_property, commit_message)
        observed_property_ids.append(op_id)

    network_ids = (
        [
            get_or_create(client, Network(name=name), commit_message)
            for name in split_values(require_field(procedure, "network_name"))
        ]
        if networks
        else [None]
    )

    for network_id in network_ids:
        for index, observed_property_id in enumerate(observed_property_ids):
            uom = get_list_value(uoms, index)

            constraints = [
                parse_json_value(procedure.get(f"constraint_{i}"))
                for i in range(1, 4)
            ]
            constraints = [c for c in constraints if c is not None]

            properties = {
                "samplingFrequency": procedure.get("sampling_frequency"),
                "acquisitionFrequency": procedure.get("acquisition_frequency"),
                "constraints": constraints or None,
                "calculationMethod": clean_value(
                    procedure.get("calculation_method")
                ),
            }

            properties = {
                key: value
                for key, value in properties.items()
                if value is not None
            }

            if not properties:
                properties = None

            datastream = Datastream(
                name=get_list_value(
                    datastream_names,
                    index,
                    get_list_value(
                        observed_property_names,
                        index,
                        procedure["sensor_name"],
                    ),
                ),
                description=get_list_value(datastream_descriptions, index, "")
                or "",
                observation_type=(
                    "http://www.opengis.net/def/observationType/OGC-OM/2.0/"
                    "OM_Measurement"
                ),
                unit_of_measurement={
                    "name": UOM_MAPPING.get(uom, uom),
                    "symbol": uom,
                },
                properties=properties,
                # ponytail: datastream_begin column dropped, istsos4-client
                # never sends Datastream.phenomenonTime (server-computed).
                network=network_id,
                thing=thing_id,
                sensor=sensor_id,
                observed_property=observed_property_id,
            )
            get_or_create(client, datastream, commit_message)


def has_login(url):
    """/Login exists only with AUTHORIZATION=1. Probed with an empty POST: 422
    (missing credentials) when it exists, 404/405 when it does not. A GET is
    no use: with ANONYMOUS_VIEWER=1 it gets 404 even when /Login exists."""
    response = requests.post(f"{url.rstrip('/')}/Login", timeout=30)
    return response.status_code not in (404, 405)


def has_networks(client):
    """/Networks exists only with NETWORK=1. Asked with the client's login,
    because with authorization an anonymous request gets 401 either way."""
    try:
        next(client.iter_list(Network, top=1), None)
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            return False
        raise
    return True


def make_client():
    """Client for ISTSOS4_URL. Credentials are optional, and ignored when the
    instance has no authorization."""
    url = os.environ["ISTSOS4_URL"]
    user = os.getenv("ISTSOS4_USERNAME", "").strip() or None
    if user and not has_login(url):
        print(f"{url} has no authorization: ignoring its credentials.")
        user = None
    password = os.getenv("ISTSOS4_PASSWORD", "").strip() or None
    return Client(url, user, password if user else None)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Import sensors and datastreams from an Excel template into istSOS4, or with --observations their observations."
    )
    parser.add_argument("xlsx_path", help="Path to the Excel file to import.")
    parser.add_argument(
        "--sheet-name",
        default="Sheet1",
        help="Worksheet name to read. Defaults to Sheet1. Ignored with --observations.",
    )
    parser.add_argument(
        "--commit-message",
        default="Import from Excel",
        help="Commit message sent to istSOS4.",
    )
    parser.add_argument(
        "--observations",
        action="store_true",
        help="Import observations into existing Datastreams: file named <thing>_<YYYYMMDDhhmmss+hhmm>.xlsx, one sheet per Datastream.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="With --observations: replace the stored observations in each sheet's time range.",
    )
    parser.add_argument(
        "--qc",
        type=int,
        help="With --observations: resultQuality for every observation, instead of the resultQuality column.",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    xlsx_path = Path(args.xlsx_path).expanduser().resolve()
    if not xlsx_path.exists():
        raise FileNotFoundError(f"Excel file not found: {xlsx_path}")

    client = make_client()
    if args.observations:
        sent = import_observations(
            client, xlsx_path, args.commit_message, args.force, args.qc
        )
        print(f"Imported {sent} observations into {client.base_url}.")
        return

    things = read_configuration(xlsx_path, args.sheet_name)
    networks = has_networks(client)
    run_time = datetime.now().astimezone().isoformat(timespec="seconds")
    commit_message = f"execution time {run_time}, {args.commit_message} for {xlsx_path.name}"

    for procedure in things:
        create_entities(procedure, client, commit_message, networks)

    print(f"Imported {len(things)} rows into {client.base_url}.")


if __name__ == "__main__":
    main()
