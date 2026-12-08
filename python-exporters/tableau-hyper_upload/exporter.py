from dataiku.exporter import Exporter

from tableau_uploader import TableauUploader


class TableauHyperExporter(Exporter):
    """Adapts the Tableau uploader to the DSS exporter interface."""

    def __init__(self, config, plugin_config):
        """Initializes the DSS exporter and its Tableau uploader."""
        Exporter.__init__(self, config, plugin_config)
        self.uploader = TableauUploader(config, plugin_config)

    def open(self, schema):
        """Initializes the temporary Hyper file through the uploader."""
        self.uploader.open(schema)

    def open_to_file(self, schema, destination_file_path):
        """Leaves file output unused for this server upload exporter."""
        pass

    def write_row(self, row):
        """Passes a row to the uploader."""
        self.uploader.write_row(row)

    def close(self):
        """Publishes the datasource and cleans temporary storage through the uploader."""
        self.uploader.close()
