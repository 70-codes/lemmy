use crate::{
  protocol::create_or_update::{
    note::CreateOrUpdateNote,
    note_wrapper::CreateOrUpdateNoteWrapper,
    private_message::CreateOrUpdatePrivateMessage,
  },
  verify_person,
};
use activitypub_federation::{config::Data, fetch::object_id::ObjectId, traits::Activity};
use lemmy_api_utils::context::LemmyContext;
use lemmy_apub_objects::{
  objects::{community::ApubCommunity, person::ApubPerson},
  utils::protocol::InCommunity,
};
use lemmy_utils::error::{LemmyError, LemmyResult};
use serde_json::{from_value, to_value};
use url::Url;

/// In Activitypub, both private messages and comments are represented by `type: Note` which
/// makes it difficult to distinguish them. This wrapper handles receiving of both types, and
/// routes them to the correct handler.
#[async_trait::async_trait]
impl Activity for CreateOrUpdateNoteWrapper {
  type DataType = LemmyContext;
  type Error = LemmyError;

  fn id(&self) -> &Url {
    &self.id
  }

  fn actor(&self) -> &Url {
    &self.actor
  }

  /// Reject activities from banned actors before doing any work in `receive()`.
  ///
  /// This only depends on `self.actor`, which is shared by both the comment and private-message
  /// shapes, so it can run without knowing which one we're dealing with. It's also cheap: the
  /// actor was already dereferenced by the federation framework before `verify()` is called (to
  /// check the HTTP signature), so `verify_person` here is a cached DB lookup, not an HTTP fetch.
  ///
  /// (The blocklist check for `self.actor`'s instance happens earlier still, in
  /// `RawAnnouncableActivities::receive` / `AnnounceActivity::receive` in `community/announce.rs`
  /// -- before `community()` is even called -- so it isn't repeated here.)
  ///
  /// `CreateOrUpdateNote` and `CreateOrUpdatePrivateMessage` are never reached directly by the
  /// framework's verify-then-receive contract -- they're only ever invoked from inside this
  /// type's `receive()`. This `verify()` is the only call in the chain that the framework
  /// guarantees runs before `receive()`, so this is where actor-level gating belongs.
  async fn verify(&self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    let actor = ObjectId::<ApubPerson>::from(self.actor.clone());
    verify_person(&actor, context).await?;
    Ok(())
  }

  async fn receive(self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    // Use serde to convert NoteWrapper either into Comment or PrivateMessage,
    // depending on conditions below. This works because NoteWrapper keeps all
    // additional data in field `other: Map<String, Value>`.
    let val = to_value(self)?;

    // Comments carry `inReplyTo`, private messages don't (see the `Note` and `PrivateMessage`
    // protocol structs). Decide which type we're dealing with by inspecting the raw json
    // directly, rather than using `community(context)` as a probe: that call dereferences
    // `inReplyTo` and can fetch (and persist) a remote post and its ancestor comments over HTTP.
    // We don't want that side effect to happen as part of picking which handler to call.
    let is_comment = val
      .get("object")
      .and_then(|object| object.get("inReplyTo"))
      .is_some();

    if is_comment {
      let comment: CreateOrUpdateNote = from_value(val)?;
      CreateOrUpdateNote::verify(&comment, context).await?;
      CreateOrUpdateNote::receive(comment, context).await?;
    } else {
      let private_message: CreateOrUpdatePrivateMessage = from_value(val)?;
      CreateOrUpdatePrivateMessage::verify(&private_message, context).await?;
      CreateOrUpdatePrivateMessage::receive(private_message, context).await?;
    }
    Ok(())
  }
}

impl InCommunity for CreateOrUpdateNoteWrapper {
  async fn community(&self, context: &Data<LemmyContext>) -> LemmyResult<ApubCommunity> {
    // Same logic as in receive. In case this is a private message, an error is returned.
    let val = to_value(self)?;
    let comment: CreateOrUpdateNote = from_value(val.clone())?;
    comment.community(context).await
  }
}

#[cfg(test)]
mod tests {
  use crate::{
    activity_lists::AnnouncableActivities,
    protocol::{
      IdOrNestedObject,
      community::announce::{AnnounceActivity, RawAnnouncableActivities},
    },
  };
  use activitypub_federation::{
    fetch::object_id::ObjectId,
    kinds::activity::AnnounceType,
    traits::Activity,
  };
  use lemmy_api_utils::context::LemmyContext;
  use lemmy_apub_objects::utils::test::file_to_json_object;
  use lemmy_db_schema::{
    source::{
      federation_blocklist::{FederationBlockList, FederationBlockListForm},
      instance::Instance,
    },
    test_data::TestData,
  };
  use lemmy_utils::error::{LemmyErrorType, LemmyResult, UntranslatedError};
  use serde_json::Value;
  use serial_test::serial;
  use url::Url;

  /// The hoisted actor/blocklist gate added to `CreateOrUpdateNoteWrapper::verify` must fire on
  /// both routes that lead to it:
  ///
  /// - Direct shared-inbox delivery: `RawAnnouncableActivities::receive`
  ///   (`community/announce.rs:47-73`) converts the raw activity into `AnnouncableActivities`
  ///   and calls `.verify()` on it (line 60), *before* `.receive()` (line 62).
  /// - `Announce`-wrapped delivery: `AnnounceActivity::receive`
  ///   (`community/announce.rs:157-174`) unwraps the inner `RawAnnouncableActivities` (here a
  ///   `NestedObject`, so no extra fetch) and likewise calls `.verify()` (line 171) before
  ///   `.receive()` (line 172).
  ///
  /// Both call sites dispatch through the same `enum_delegate`-generated
  /// `AnnouncableActivities::verify`, which for the `CreateOrUpdateNoteWrapper` variant is the
  /// method we changed. This test proves both routes reach it and reject a comment whose actor
  /// is on a blocklisted instance -- without ever dereferencing the actor over HTTP (the test
  /// federation config sets `http_fetch_limit(0)`, so any such attempt would itself error out).
  #[tokio::test]
  #[serial]
  async fn test_verify_gate_fires_on_direct_and_announce_paths() -> LemmyResult<()> {
    let context = LemmyContext::init_test_context().await;
    let test_data = TestData::create(&mut context.pool()).await?;

    // Block the instance that the activity's actor (`http://ds9.lemmy.ml/u/lemmy_alpha`)
    // belongs to.
    let blocked_instance = Instance::read_or_create(&mut context.pool(), "ds9.lemmy.ml").await?;
    FederationBlockList::block(
      &mut context.pool(),
      &FederationBlockListForm::new(blocked_instance.id, None),
    )
    .await?;

    let json: Value = file_to_json_object(
      "../apub/assets/lemmy/activities/create_or_update/create_comment.json",
    )?;

    // Direct shared-inbox path.
    let raw: RawAnnouncableActivities = serde_json::from_value(json.clone())?;
    let direct: AnnouncableActivities = raw.clone().try_into()?;
    let direct_result = direct.verify(&context).await;

    // Announce-wrapped path. `IdOrNestedObject::NestedObject(raw).object()` returns `raw`
    // unchanged with no I/O, exercising the same conversion + verify call the real Announce
    // handler makes.
    let announced: AnnouncableActivities = IdOrNestedObject::NestedObject(raw)
      .object(&context)
      .await?
      .try_into()?;
    let announce_result = announced.verify(&context).await;

    for result in [direct_result, announce_result] {
      let err = result.expect_err("activity from blocklisted instance must be rejected");
      assert!(
        matches!(
          err.error_type,
          LemmyErrorType::UntranslatedError(Some(UntranslatedError::DomainBlocked(_)))
        ),
        "expected DomainBlocked, got {:?}",
        err.error_type
      );
    }

    test_data.delete(&mut context.pool()).await?;
    Instance::delete_all(&mut context.pool()).await?;
    Ok(())
  }

  /// Proves that the blocklist gate added to `RawAnnouncableActivities::receive` /
  /// `AnnounceActivity::receive` (`community/announce.rs`) runs *before* `community()` -- and
  /// therefore before `get_parents()` dereferences `inReplyTo`.
  ///
  /// `create_comment.json`'s `inReplyTo` (`http://ds9.lemmy.ml/post/1`) is not present in the
  /// test database, and `LemmyContext::init_test_context()` sets `http_fetch_limit(0)`. So if
  /// `community()` ran *before* the blocklist check, `get_parents()` would try to dereference
  /// `inReplyTo` over HTTP and fail with `Error::RequestLimit` -- not `DomainBlocked`. Getting
  /// `DomainBlocked` directly out of `receive()` proves the new early gate ran first and
  /// short-circuited before any fetch of `inReplyTo` was attempted.
  #[tokio::test]
  #[serial]
  async fn test_blocklist_gate_runs_before_community_fetch() -> LemmyResult<()> {
    let context = LemmyContext::init_test_context().await;
    let test_data = TestData::create(&mut context.pool()).await?;

    let blocked_instance = Instance::read_or_create(&mut context.pool(), "ds9.lemmy.ml").await?;
    FederationBlockList::block(
      &mut context.pool(),
      &FederationBlockListForm::new(blocked_instance.id, None),
    )
    .await?;

    let json: Value = file_to_json_object(
      "../apub/assets/lemmy/activities/create_or_update/create_comment.json",
    )?;
    let raw: RawAnnouncableActivities = serde_json::from_value(json)?;

    // Direct shared-inbox path: `RawAnnouncableActivities::receive`.
    let direct_err = raw
      .clone()
      .receive(&context)
      .await
      .expect_err("activity from blocklisted instance must be rejected");
    assert!(
      matches!(
        direct_err.error_type,
        LemmyErrorType::UntranslatedError(Some(UntranslatedError::DomainBlocked(_)))
      ),
      "expected DomainBlocked (gate before community()/get_parents), got {:?} -- if this is \
       RequestLimit instead, the blocklist check ran *after* an attempted HTTP fetch of \
       `inReplyTo`",
      direct_err.error_type
    );

    // Announce-wrapped path: `AnnounceActivity::receive`. `NestedObject(raw)` means
    // `self.object.object()` returns `raw` with no I/O, so this exercises the same conversion +
    // gate the real Announce handler runs into before its own `community()` call.
    let announce = AnnounceActivity {
      actor: ObjectId::parse("http://enterprise.lemmy.ml/c/main")?,
      to: vec![],
      cc: vec![],
      kind: AnnounceType::Announce,
      id: Url::parse("http://enterprise.lemmy.ml/activities/announce/test")?,
      object: IdOrNestedObject::NestedObject(raw),
    };
    let announce_err = announce
      .receive(&context)
      .await
      .expect_err("activity from blocklisted instance must be rejected");
    assert!(
      matches!(
        announce_err.error_type,
        LemmyErrorType::UntranslatedError(Some(UntranslatedError::DomainBlocked(_)))
      ),
      "expected DomainBlocked (gate before community()/get_parents), got {:?}",
      announce_err.error_type
    );

    test_data.delete(&mut context.pool()).await?;
    Instance::delete_all(&mut context.pool()).await?;
    Ok(())
  }
}
