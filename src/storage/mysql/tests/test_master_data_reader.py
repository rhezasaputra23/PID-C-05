import unittest

from storage.mysql.load_master_data import read_master_data


class FakeCursor:
    def __init__(self):
        self.rows = []
        self.closed = False

    def execute(self, query):
        if "FROM terminals" in query:
            self.rows = [
                {
                    "stop_id": "T-01",
                    "stop_name": "Terminal A",
                    "latitude": -7.9,
                    "longitude": 112.6,
                    "geofence_radius_m": 50,
                    "verification_status": "coordinates_provided",
                }
            ]
        elif "FROM routes" in query:
            self.rows = [
                {
                    "route_id": "R-01",
                    "route_name": "North-South",
                    "start_terminal_id": "T-01",
                    "end_terminal_id": "T-02",
                    "status": "active",
                }
            ]
        elif "FROM buses" in query:
            self.rows = [{"bus_id": "BUS-R01-01", "route_id": "R-01"}]
        else:
            raise AssertionError(f"Unexpected query: {query}")

    def fetchall(self):
        return self.rows

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self):
        self.cursor_instance = FakeCursor()
        self.dictionary_cursor = False

    def cursor(self, *, dictionary):
        self.dictionary_cursor = dictionary
        return self.cursor_instance


class MasterDataReaderTests(unittest.TestCase):
    def test_reads_warehouse_master_data_and_closes_cursor(self):
        connection = FakeConnection()

        master_data = read_master_data(connection)

        self.assertTrue(connection.dictionary_cursor)
        self.assertEqual(master_data["terminals"][0]["stop_id"], "T-01")
        self.assertEqual(master_data["routes"][0]["route_id"], "R-01")
        self.assertEqual(master_data["buses"][0]["bus_id"], "BUS-R01-01")
        self.assertTrue(connection.cursor_instance.closed)


if __name__ == "__main__":
    unittest.main()
