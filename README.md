### Notes

This is a newly added pipeline for handling replace mapping logic.
MDM02 was originally handled in data_transport.
Due to time contrainst, the bronze to silver process for MDM02
still remains in data_transport, but should be moved to this cloud run for better clarity



docker build --platform=linux/amd64 -t asia-east1-docker.pkg.dev/twmoe-bigdata-prod/twmoe-bigdata-cdp-ar-data-transport-01/mdm_pipeline:latest .

docker push asia-east1-docker.pkg.dev/twmoe-bigdata-prod/twmoe-bigdata-cdp-ar-data-transport-01/mdm_pipeline:latest