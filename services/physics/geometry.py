"""Spherical position updates and short-baseline metric displacement."""

import math


EARTH_RADIUS_M = 6_371_008.8


def angle_difference(target, origin):
    return (target - origin + math.pi) % math.tau - math.pi


def move(position, bearing, meters):
    if not meters:
        return position
    lat, lon = map(math.radians, position)
    arc = meters / EARTH_RADIUS_M
    sine_lat = math.sin(lat) * math.cos(arc) + math.cos(lat) * math.sin(arc) * math.cos(bearing)
    new_lat = math.asin(max(-1, min(1, sine_lat)))
    new_lon = lon + math.atan2(
        math.sin(bearing) * math.sin(arc) * math.cos(lat),
        math.cos(arc) - math.sin(lat) * math.sin(new_lat),
    )
    return math.degrees(new_lat), (math.degrees(new_lon) + 180) % 360 - 180


def displacement(start, end):
    """Return a great-circle distance and clockwise initial bearing in radians."""
    lat1, lon1 = map(math.radians, start)
    lat2, lon2 = map(math.radians, end)
    dlon = angle_difference(lon2, lon1)
    haversine = math.sin((lat2 - lat1) / 2) ** 2
    haversine += math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    distance = 2 * EARTH_RADIUS_M * math.asin(math.sqrt(max(0, min(1, haversine))))
    bearing = math.atan2(
        math.sin(dlon) * math.cos(lat2),
        math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon),
    )
    return distance, bearing


def east_north(distance, bearing):
    return distance * math.sin(bearing), distance * math.cos(bearing)
