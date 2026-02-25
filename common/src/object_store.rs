use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::primitives::ByteStream;

use crate::error::MatrixError;

/// Read UTF-8 text object from S3-compatible storage.
pub async fn s3_get_text(
    client: &Client,
    bucket: &str,
    key: &str,
) -> Result<Option<String>, MatrixError> {
    let response = client.get_object().bucket(bucket).key(key).send().await;
    let output = match response {
        Ok(output) => output,
        Err(error) => {
            if let SdkError::ServiceError(service_error) = &error
                && matches!(service_error.err(), GetObjectError::NoSuchKey(_))
            {
                return Ok(None);
            }

            let message = error.to_string();
            if message.contains("NoSuchKey")
                || message.contains("NotFound")
                || message.contains("does not exist")
            {
                return Ok(None);
            }
            return Err(MatrixError::Storage(format!(
                "read object {key} failed: {message}"
            )));
        }
    };

    let bytes = output
        .body
        .collect()
        .await
        .map_err(|error| MatrixError::Storage(format!("read object body failed: {error}")))?
        .into_bytes();
    let text = String::from_utf8(bytes.to_vec())
        .map_err(|error| MatrixError::Storage(format!("object is not utf8: {error}")))?;
    Ok(Some(text))
}

/// Write UTF-8 text object to S3-compatible storage.
pub async fn s3_put_text(
    client: &Client,
    bucket: &str,
    key: &str,
    value: &str,
) -> Result<(), MatrixError> {
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(value.as_bytes().to_vec()))
        .send()
        .await
        .map_err(|error| MatrixError::Storage(format!("write object {key} failed: {error}")))?;
    Ok(())
}
