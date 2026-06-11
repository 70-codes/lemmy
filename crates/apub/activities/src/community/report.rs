use super::{local_community, report_inboxes};
use crate::{
  activity_lists::AnnouncableActivities,
  check_community_deleted_or_removed,
  generate_activity_id,
  protocol::community::{
    announce::AnnounceActivity,
    report::{Report, ReportObject},
  },
  send_lemmy_activity,
};
use activitypub_federation::{
  config::Data,
  fetch::object_id::ObjectId,
  kinds::activity::FlagType,
  traits::{Activity, Object},
};
use either::Either;
use lemmy_api_utils::{
  context::LemmyContext,
  utils::{
    check_comment_deleted_or_removed,
    check_community_deleted_removed,
    check_post_deleted_or_removed,
  },
};
use lemmy_apub_objects::{
  objects::{
    PostOrComment,
    ReportableObjects,
    community::ApubCommunity,
    instance::ApubSite,
    person::ApubPerson,
  },
  utils::functions::{
    check_apub_id_valid_with_strictness,
    verify_person_in_community,
    verify_person_in_site_or_community,
  },
};
use lemmy_db_schema::{
  source::{
    comment_report::{CommentReport, CommentReportForm},
    community::Community,
    community_report::{CommunityReport, CommunityReportForm},
    post::Post,
    post_report::{PostReport, PostReportForm},
    private_message_report::{PrivateMessageReport, PrivateMessageReportForm},
  },
  traits::Reportable,
};
use lemmy_diesel_utils::traits::Crud;
use lemmy_utils::error::{LemmyError, LemmyResult};
use url::Url;

impl Report {
  pub(crate) fn new(
    object_id: &ObjectId<ReportableObjects>,
    actor: &ApubPerson,
    receiver: &Either<ApubSite, ApubCommunity>,
    reason: Option<String>,
    context: &Data<LemmyContext>,
  ) -> LemmyResult<Self> {
    let kind = FlagType::Flag;
    let id = generate_activity_id(kind.clone(), context)?;
    Ok(Report {
      actor: actor.id().clone().into(),
      to: [receiver.id().clone().into()],
      object: ReportObject::Lemmy(object_id.clone()),
      summary: reason,
      content: None,
      kind,
      id: id.clone(),
      audience: receiver.as_ref().right().map(|c| c.ap_id.clone().into()),
    })
  }

  pub(crate) async fn send(
    object_id: ObjectId<ReportableObjects>,
    actor: &ApubPerson,
    receiver: &Either<ApubSite, ApubCommunity>,
    reason: String,
    context: Data<LemmyContext>,
  ) -> LemmyResult<()> {
    let report = Self::new(&object_id, actor, receiver, Some(reason), &context)?;
    let inboxes = report_inboxes(object_id, receiver, actor, &context).await?;

    send_lemmy_activity(&context, report, actor, inboxes, false).await
  }
}

#[async_trait::async_trait]
impl Activity for Report {
  type DataType = LemmyContext;
  type Error = LemmyError;

  fn id(&self) -> &Url {
    &self.id
  }

  fn actor(&self) -> &Url {
    self.actor.inner()
  }

  async fn verify(&self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    // Reject activities from blocklisted instances before any of the dereferences below, which
    // can fetch (and persist) remote objects over HTTP. Mirrors the gate added to
    // `RawAnnouncableActivities::receive` / `AnnounceActivity::receive` in
    // `community/announce.rs` -- needed here too because a `Report` sent directly to the shared
    // inbox is dispatched as `SharedInboxActivities::Report` and never goes through
    // `announce.rs`.
    check_apub_id_valid_with_strictness(self.actor.inner(), false, context).await?;

    let receiver = self.to[0].dereference(context).await?;
    verify_person_in_site_or_community(&self.actor, &receiver, context).await?;
    match self.object.dereference(context).await? {
      ReportableObjects::Left(PostOrComment::Left(post)) => {
        let community: ApubCommunity = Community::read(&mut context.pool(), post.community_id)
          .await?
          .into();
        check_community_deleted_or_removed(&community)?;
        verify_person_in_community(&self.actor, &community, context).await?;
        check_post_deleted_or_removed(&post)?;
      }
      ReportableObjects::Left(PostOrComment::Right(comment)) => {
        let post = Post::read(&mut context.pool(), comment.post_id).await?;
        let community: ApubCommunity = Community::read(&mut context.pool(), post.community_id)
          .await?
          .into();
        verify_person_in_community(&self.actor, &community, context).await?;
        check_community_deleted_or_removed(&community)?;
        check_comment_deleted_or_removed(&comment)?;
      }
      ReportableObjects::Right(Either::Left(community)) => {
        check_community_deleted_removed(&community)?;
      }
      ReportableObjects::Right(Either::Right(_private_message)) => {}
    }
    Ok(())
  }

  async fn receive(self, context: &Data<Self::DataType>) -> LemmyResult<()> {
    let actor = self.actor.dereference(context).await?;
    let reason = self.reason()?;
    match self.object.dereference(context).await? {
      ReportableObjects::Left(PostOrComment::Left(post)) => {
        let report_form = PostReportForm {
          creator_id: actor.id,
          post_id: post.id,
          original_post_name: post.name.clone(),
          original_post_url: post.url.clone(),
          reason,
          original_post_body: post.body.clone(),
          violates_instance_rules: false,
        };
        PostReport::report(&mut context.pool(), &report_form).await?;
      }
      ReportableObjects::Left(PostOrComment::Right(comment)) => {
        let report_form = CommentReportForm {
          creator_id: actor.id,
          comment_id: comment.id,
          original_comment_text: comment.content.clone(),
          reason,
          violates_instance_rules: false,
        };
        CommentReport::report(&mut context.pool(), &report_form).await?;
      }
      ReportableObjects::Right(Either::Left(community)) => {
        let report_form = CommunityReportForm {
          creator_id: actor.id,
          community_id: community.id,
          reason,
          original_community_name: community.name.clone(),
          original_community_title: community.title.clone(),
          original_community_banner: community.banner.clone(),
          original_community_icon: community.icon.clone(),
          original_community_summary: community.summary.clone(),
          original_community_sidebar: community.sidebar.clone(),
        };
        CommunityReport::report(&mut context.pool(), &report_form).await?;
      }
      ReportableObjects::Right(Either::Right(private_message)) => {
        let form = PrivateMessageReportForm {
          creator_id: actor.id,
          private_message_id: private_message.id,
          original_pm_text: private_message.content.clone(),
          reason,
        };
        PrivateMessageReport::report(&mut context.pool(), &form).await?;
      }
    };

    let receiver = self.to[0].dereference(context).await?;
    if let Some(community) = local_community(&receiver) {
      // forward to remote mods
      let object_id = self.object.object_id(context).await?;
      let announce = AnnouncableActivities::Report(self);
      let announce = AnnounceActivity::new(announce.try_into()?, community, context)?;
      let inboxes = report_inboxes(object_id, &receiver, &actor, context).await?;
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

  /// `Report` activities sent directly to the shared inbox (`SharedInboxActivities::Report`)
  /// never go through `community/announce.rs`'s blocklist gate, so `Report::verify` needs its
  /// own check -- mirroring the gate added there.
  ///
  /// `report_page.json`'s `to[0]` (`http://enterprise.lemmy.ml/c/main`) and `object`
  /// (`http://enterprise.lemmy.ml/post/7`) are not present in the test database, and
  /// `LemmyContext::init_test_context()` sets `http_fetch_limit(0)`. So if either of those were
  /// dereferenced before the blocklist check, `verify()` would fail with `Error::RequestLimit`
  /// instead of `DomainBlocked`.
  #[tokio::test]
  #[serial]
  async fn test_verify_rejects_blocklisted_actor_before_dereferencing() -> LemmyResult<()> {
    let context = LemmyContext::init_test_context().await;
    let test_data = TestData::create(&mut context.pool()).await?;

    // report_page.json's actor is `http://ds9.lemmy.ml/u/lemmy_alpha`.
    let blocked_instance = Instance::read_or_create(&mut context.pool(), "ds9.lemmy.ml").await?;
    FederationBlockList::block(
      &mut context.pool(),
      &FederationBlockListForm::new(blocked_instance.id, None),
    )
    .await?;

    let report: Report =
      file_to_json_object("../apub/assets/lemmy/activities/community/report_page.json")?;
    let err = report
      .verify(&context)
      .await
      .expect_err("activity from blocklisted instance must be rejected");
    assert!(
      matches!(
        err.error_type,
        LemmyErrorType::UntranslatedError(Some(UntranslatedError::DomainBlocked(_)))
      ),
      "expected DomainBlocked (gate before to[0]/object dereference), got {:?}",
      err.error_type
    );

    test_data.delete(&mut context.pool()).await?;
    Instance::delete_all(&mut context.pool()).await?;
    Ok(())
  }
}
