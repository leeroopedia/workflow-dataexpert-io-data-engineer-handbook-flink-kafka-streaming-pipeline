"""
Geolocation User Defined Function (UDF) for IP address enrichment.

Uses the ip2location.io API to resolve IP addresses into country, state,
and city information. Registered as a Flink scalar UDF for use in SQL queries.
"""

import json
import os

import requests
from pyflink.table import DataTypes
from pyflink.table.udf import ScalarFunction, udf


class GetLocation(ScalarFunction):
    """Flink scalar UDF that resolves an IP address to geolocation data.

    Calls the ip2location.io REST API and returns a JSON string containing
    ``country``, ``state``, and ``city`` fields. Returns an empty JSON object
    on API failure.

    Environment Variables:
        IP_CODING_KEY: API key for ip2location.io.
    """

    def eval(self, ip_address: str) -> str:
        """Look up geolocation for a given IP address.

        Args:
            ip_address: The IP address to resolve.

        Returns:
            JSON string with ``country``, ``state``, and ``city`` keys.
        """
        url = "https://api.ip2location.io"
        response = requests.get(
            url,
            params={
                "ip": ip_address,
                "key": os.environ.get("IP_CODING_KEY"),
            },
        )

        if response.status_code != 200:
            return json.dumps({})

        data = json.loads(response.text)
        country = data.get("country_code", "")
        state = data.get("region_name", "")
        city = data.get("city_name", "")
        return json.dumps({"country": country, "state": state, "city": city})


get_location = udf(GetLocation(), result_type=DataTypes.STRING())
