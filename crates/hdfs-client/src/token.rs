//! ClientProtocol delegation-token calls. Only PQE tokens are accepted.

use hdfs_pqe::{
    present_token, reject_presented_token, DelegationTokenIdentifier, TOKEN_ALGORITHM, TOKEN_KIND,
};
use hdfs_proto::vendor::hadoop::common::{
    CancelDelegationTokenRequestProto, CancelDelegationTokenResponseProto,
    GetDelegationTokenRequestProto, GetDelegationTokenResponseProto,
    RenewDelegationTokenRequestProto, RenewDelegationTokenResponseProto, TokenProto,
};
use hdfs_proto::HdfsError;

use crate::rpc::{request, Names, Rpc};

/// Fetch a PQE delegation token for `renewer`.
pub fn get_delegation_token<R: Rpc>(
    names: &mut Names<'_, R>,
    renewer: &str,
) -> Result<TokenProto, HdfsError> {
    let response: GetDelegationTokenResponseProto = request(
        names,
        "getDelegationToken",
        &GetDelegationTokenRequestProto {
            renewer: renewer.to_string(),
        },
    )?;
    let token = response
        .token
        .ok_or_else(|| HdfsError::Protocol("NameNode returned no PQE delegation token".into()))?;
    reject_presented_token(&token.kind, &token.identifier, &token.password)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(token)
}

/// Renew a PQE delegation token. Returns the new expiry in milliseconds.
pub fn renew_delegation_token<R: Rpc>(
    names: &mut Names<'_, R>,
    token: &TokenProto,
) -> Result<u64, HdfsError> {
    reject_presented_token(&token.kind, &token.identifier, &token.password)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let response: RenewDelegationTokenResponseProto = request(
        names,
        "renewDelegationToken",
        &RenewDelegationTokenRequestProto {
            token: token.clone(),
        },
    )?;
    Ok(response.new_expiry_time)
}

/// Cancel a PQE delegation token.
pub fn cancel_delegation_token<R: Rpc>(
    names: &mut Names<'_, R>,
    token: &TokenProto,
) -> Result<(), HdfsError> {
    reject_presented_token(&token.kind, &token.identifier, &token.password)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let _: CancelDelegationTokenResponseProto = request(
        names,
        "cancelDelegationToken",
        &CancelDelegationTokenRequestProto {
            token: token.clone(),
        },
    )?;
    Ok(())
}

/// Present `token` on later RPC connection contexts.
pub fn install_delegation_token(token: &TokenProto) -> Result<(), HdfsError> {
    reject_presented_token(&token.kind, &token.identifier, &token.password)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    hdfs_pqe::install_presented_token(Some(present_token(token)));
    Ok(())
}

/// Stop presenting a delegation token.
pub fn clear_delegation_token() {
    hdfs_pqe::install_presented_token(None);
}

/// Clear, inspectable PQE token serialization for CLI and files.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SerializedPqeToken {
    pub kind: String,
    pub service: String,
    pub algorithm: String,
    pub owner: String,
    pub renewer: String,
    pub real_user: String,
    pub issue_date: u64,
    pub max_date: u64,
    pub sequence: u32,
    pub master_key_id: u32,
    pub identifier_b64: String,
    pub password_b64: String,
}

impl SerializedPqeToken {
    pub fn from_token(token: &TokenProto) -> Result<Self, HdfsError> {
        reject_presented_token(&token.kind, &token.identifier, &token.password)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let ident = DelegationTokenIdentifier::decode(&token.identifier)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        Ok(Self {
            kind: token.kind.clone(),
            service: token.service.clone(),
            algorithm: TOKEN_ALGORITHM.into(),
            owner: ident.owner,
            renewer: ident.renewer,
            real_user: ident.real_user,
            issue_date: ident.issue_date,
            max_date: ident.max_date,
            sequence: ident.sequence,
            master_key_id: ident.master_key_id,
            identifier_b64: b64(&token.identifier),
            password_b64: b64(&token.password),
        })
    }

    pub fn to_token(&self) -> Result<TokenProto, HdfsError> {
        if self.kind != TOKEN_KIND {
            return Err(HdfsError::Protocol(format!(
                "serialized token kind {} is not {TOKEN_KIND}",
                self.kind
            )));
        }
        if self.algorithm != TOKEN_ALGORITHM {
            return Err(HdfsError::Protocol(format!(
                "serialized token algorithm {} is rejected",
                self.algorithm
            )));
        }
        let token = TokenProto {
            identifier: unb64(&self.identifier_b64)?,
            password: unb64(&self.password_b64)?,
            kind: self.kind.clone(),
            service: self.service.clone(),
        };
        reject_presented_token(&token.kind, &token.identifier, &token.password)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        Ok(token)
    }

    pub fn to_json(&self) -> Result<String, HdfsError> {
        serde_json::to_string_pretty(self).map_err(|err| HdfsError::Protocol(err.to_string()))
    }

    pub fn from_json(text: &str) -> Result<Self, HdfsError> {
        serde_json::from_str(text).map_err(|err| HdfsError::Protocol(err.to_string()))
    }
}

fn b64(bytes: &[u8]) -> String {
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes)
}

fn unb64(text: &str) -> Result<Vec<u8>, HdfsError> {
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, text)
        .map_err(|_| HdfsError::Protocol("token field is not valid base64".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_rejects_classical_token_before_rpc() {
        let token = TokenProto {
            identifier: vec![0, 1, 2],
            password: vec![0u8; 20],
            kind: "HDFS_DELEGATION_TOKEN".into(),
            service: "nn".into(),
        };
        assert!(reject_presented_token(&token.kind, &token.identifier, &token.password).is_err());
        assert!(SerializedPqeToken::from_token(&token).is_err());
        let unsigned = TokenProto {
            identifier: vec![0],
            password: Vec::new(),
            kind: TOKEN_KIND.into(),
            service: "nn".into(),
        };
        assert!(
            reject_presented_token(&unsigned.kind, &unsigned.identifier, &unsigned.password)
                .is_err()
        );
    }
}
