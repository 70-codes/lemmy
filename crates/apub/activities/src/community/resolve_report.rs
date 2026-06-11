use super::{local_community, report_inboxes, verify_mod_or_admin_action};
use crate::{
  activity_lists::AnnouncableActivities,
  generate_activity_id,
  protocol::community::{
    announce::AnnounceActivity,
    report::Report,
    resolve_report::{ResolveReport, ResolveType},
  },
  send_lemmy_activity,
};
use activitypub_federation::{
  config::Data,
  fetch::object_id::ObjectId,
  protocol::verification::verify_urls_match,
  traits::{Activity, Object},
};
use either::Either;
use lemmy_api_utils::context::LemmyContext;
use lemmy_apub_objects::{
  objects::{
    PostOrComment,
    ReportableObjects,
    community::ApubCommunity,
    instance::ApubSite,
    person::ApubPerson,
  },
  utils::functions::{check_apub_id_valid_with_strictness, verify_person_in_site_or_community},
};
use lemmy_db_schema::{
  source::{
    comment_report::CommentReport,
    community_report::CommunityReport,
    post_report::PostReport,
    private_message_report::PrivateMessageReport,
  },
  traits::Reportable,
};
use lemmy_utils::error::{LemmyError, LemmyResult};
use url::Url;

impl ResolveReport {
  pub(crate) async fn send(
    object_id: ObjectId<ReportableObjects>,
    actor: &ApubPerson,
    report_creator: &ApubPerson,
    receiver: &Either<ApubSite, ApubCommunity>,
    context: Data<LemmyContext>,
  ) -> LemmyResult<()> {
    let kind = ResolveType::Resolve;
    let id = generate_activity_id(kind.clone(), &context)?;
    let object = Report::new(&object_id, report_creator, receiver, None, &context)?;
    let resolve = ResolveReport {
      actor: actor.id().clone().into(),
      to: [receiver.id().clone().into()],
      object,
      kind,
      id: id.clone(),
      audience: receiver.as_ref().right().map(|c| c.ap_id.clone().into()),
    };
    let inboxes = report_inboxes(object_id, receiver, report_creator, &context).await?;

    send_lemmy_activity(&context, resolve, actor, inboxes, false).await
  }
}

#[async_trait::async_trait]
impl Activity for ResolveReport {
  type DataType = LemmyContext;
  type Error = LemmyError;

  fn id(&self) -> &Url {
    &self.id
  }

  fn actor(&self) -> &Url {
    self.actor.inner()
  }

  async fn verify(&self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    // Reject activities from blocklisted instances before any dereferences, mirroring the gate
    // in `community/announce.rs` (see `Report::verify` for why this is also needed here).
    // `self.object.verify(context)` below covers `self.object.actor` (the original reporter);
    // this covers `self.actor` (whoever is resolving the report).
    check_apub_id_valid_with_strictness(self.actor.inner(), false, context).await?;

    self.object.verify(context).await?;
    let receiver = self.object.to[0].dereference(context).await?;
    verify_person_in_site_or_community(&self.actor, &receiver, context).await?;
    verify_urls_match(self.to[0].inner(), self.object.to[0].inner())?;
    verify_mod_or_admin_action(&self.actor, &self.object.id, &receiver, context).await?;
    Ok(())
  }

  async fn receive(self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    let reporter = self.object.actor.dereference(context).await?;
    let actor = self.actor.dereference(context).await?;
    match self.object.object.dereference(context).await? {
      ReportableObjects::Left(PostOrComment::Left(post)) => {
        PostReport::resolve_apub(&mut context.pool(), post.id, reporter.id, actor.id).await?;
      }
      ReportableObjects::Left(PostOrComment::Right(comment)) => {
        CommentReport::resolve_apub(&mut context.pool(), comment.id, reporter.id, actor.id).await?;
      }
      ReportableObjects::Right(Either::Left(community)) => {
        CommunityReport::resolve_apub(&mut context.pool(), community.id, reporter.id, actor.id)
          .await?;
      }
      ReportableObjects::Right(Either::Right(private_message)) => {
        PrivateMessageReport::resolve_apub(
          &mut context.pool(),
          private_message.id,
          reporter.id,
          actor.id,
        )
        .await?;
      }
    };

    let receiver = self.object.to[0].dereference(context).await?;
    if let Some(community) = local_community(&receiver) {
      // forward to remote mods
      let object_id = self.object.object.object_id(context).await?;
      let announce = AnnouncableActivities::ResolveReport(self);
      let announce = AnnounceActivity::new(announce.try_into()?, community, context)?;
      let inboxes = report_inboxes(object_id, &receiver, &reporter, context).await?;
      send_lemmy_activity(context, announce, community, inboxes.clone(), false).await?;
    }

    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use lemmy_apub_objects::utils::test::file_to_json_object;
  use lemmy_db_schema::{
    source::{
      federation_blocklist::{FederationBlockList, FederationBlockListForm},
      instance::Instance,
    },
    test_data::TestData,
  };
  use lemmy_utils::error::{LemmyErrorType, UntranslatedError};
  use serial_test::serial;

  /// Like `Report`, `ResolveReport` activities sent directly to the shared inbox
  /// (`SharedInboxActivities::ResolveReport`) never go through `community/announce.rs`'s
  /// blocklist gate, so `ResolveReport::verify` needs its own check.
  ///
  /// `resolve_report_page.json`'s `actor` (the resolver, `http://ds9.lemmy.ml/u/lemmy_user`),
  /// `object.actor` (the original reporter, `http://ds9.lemmy.ml/u/lemmy_alpha`), and the
  /// `enterprise.lemmy.ml` urls referenced by `to[0]` / `object.to[0]` / `object.object` are all
  /// absent from the test database, with `http_fetch_limit(0)`. So if any dereference ran before
  /// the blocklist check, `verify()` would fail with `Error::RequestLimit` instead of
  /// `DomainBlocked`.
  #[tokio::test]
  #[serial]
  async fn test_verify_rejects_blocklisted_actor_before_dereferencing() -> LemmyResult<()> {
    let context = LemmyContext::init_test_context().await;
    let test_data = TestData::create(&mut context.pool()).await?;

    let blocked_instance = Instance::read_or_create(&mut context.pool(), "ds9.lemmy.ml").await?;
    FederationBlockList::block(
      &mut context.pool(),
      &FederationBlockListForm::new(blocked_instance.id, None),
    )
    .await?;

    let resolve_report: ResolveReport = file_to_json_object(
      "../apub/assets/lemmy/activities/community/resolve_report_page.json",
    )?;
    let err = resolve_report
      .verify(&context)
      .await
      .expect_err("activity from blocklisted instance must be rejected");
    assert!(
      matches!(
        err.error_type,
        LemmyErrorType::UntranslatedError(Some(UntranslatedError::DomainBlocked(_)))
      ),
      "expected DomainBlocked (gate before any dereference), got {:?}",
      err.error_type
    );

    test_data.delete(&mut context.pool()).await?;
    Instance::delete_all(&mut context.pool()).await?;
    Ok(())
  }
}
