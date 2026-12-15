//! The S3 client that every host makes.

use aws_sdk_s3::config::{Region, ResponseChecksumValidation};

/// Makes an S3 client with its own configuration and connections, in `region`, or in the
/// environment's region when it is `None`. Every engine object carries its own integrity
/// checks, so checksumming every read response only costs processor time.
pub async fn make_s3_client(region: Option<String>) -> aws_sdk_s3::Client {
   let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());

   if let Some(region) = region {
      loader = loader.region(Region::new(region));
   }

   let config = loader.load().await;
   let s3_config =
      aws_sdk_s3::config::Builder::from(&config).response_checksum_validation(ResponseChecksumValidation::WhenRequired).build();

   aws_sdk_s3::Client::from_conf(s3_config)
}
