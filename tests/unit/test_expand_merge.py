from app.sta2rest.sta_parser.lexer import Lexer
from app.sta2rest.sta_parser.parser import Parser


def parse_expand(expand):
    return Parser(Lexer(f"$expand={expand}").tokenize()).parse().expand


def tree(expand_node):
    return {
        i.identifier: (
            tree(i.subquery.expand) if i.subquery and i.subquery.expand else {}
        )
        for i in expand_node.identifiers
    }


def test_repeated_path_with_other_expand_in_between_is_merged():
    expand = parse_expand(
        "Datastreams/Sensor,Locations,Datastreams/ObservedProperty"
    )
    assert [i.identifier for i in expand.identifiers] == [
        "Datastreams",
        "Locations",
    ]
    assert tree(expand) == {
        "Datastreams": {"Sensor": {}, "ObservedProperty": {}},
        "Locations": {},
    }


def test_merge_is_recursive_and_keeps_options():
    expand = parse_expand(
        "Datastreams/Observations($select=result),Locations,"
        "Datastreams/Observations/FeatureOfInterest"
    )
    assert tree(expand) == {
        "Datastreams": {"Observations": {"FeatureOfInterest": {}}},
        "Locations": {},
    }
    observations = expand.identifiers[0].subquery.expand.identifiers[0]
    assert [i.name for i in observations.subquery.select.identifiers] == [
        "result"
    ]


def test_adjacent_paths_unchanged():
    expand = parse_expand("Datastreams/Sensor,Datastreams/ObservedProperty")
    assert tree(expand) == {
        "Datastreams": {"Sensor": {}, "ObservedProperty": {}}
    }
