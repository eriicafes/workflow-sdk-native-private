//! The protocol's calls made through a World's namespaces, and the
//! namespaces of a World served from its protocol calls.

use super::*;

/// Makes a call the core or the RPC server names by its protocol form.
pub(crate) async fn call(world: &dyn World, call: WorldCall) -> Result<WorldResult, WorldError> {
    match call {
        WorldCall::RunsGet(input) => world
            .runs()
            .get(input)
            .await
            .map(|x| WorldResult::Run(Box::new(x))),
        WorldCall::RunsGetEncryptionKey(input) => world
            .get_encryption_key_for_run(input)
            .await
            .map(WorldResult::EncryptionKey),
        WorldCall::EventsCreate(input) => world
            .events()
            .create(*input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsCreateBatch(input) => world
            .events()
            .create_batch(input)
            .await
            .map(WorldResult::EventBatch),
        WorldCall::EventsGet(input) => world
            .events()
            .get(input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsList(input) => world.events().list(input).await.map(WorldResult::Events),
        WorldCall::EventsListByCorrelationId(input) => world
            .events()
            .list_by_correlation_id(input)
            .await
            .map(|page| {
                WorldResult::Events(EventListResponse {
                    data: page.data,
                    cursor: page.cursor,
                    has_more: page.has_more,
                    snapshot: None,
                    max_events: None,
                })
            }),
        WorldCall::StreamsWriteMulti(input) => world
            .streams()
            .write_multi(input)
            .await
            .map(|()| WorldResult::Done),
        WorldCall::StreamsClose(input) => world
            .streams()
            .close(input)
            .await
            .map(|()| WorldResult::Done),
        WorldCall::HooksGetByToken(input) => world
            .hooks()
            .get_by_token(input)
            .await
            .map(|x| WorldResult::Hook(Box::new(x))),
        WorldCall::LocksTick(input) => world
            .locks()
            .ok_or_else(|| unsupported("locks.tick"))?
            .tick(input)
            .await
            .map(WorldResult::LockTick),
        WorldCall::Queue(input) => world.queue(*input).await.map(WorldResult::Queued),
        WorldCall::QueueBatch(input) => {
            world.queue_batch(input).await.map(WorldResult::QueuedBatch)
        }
    }
}

/// Makes a client call by its protocol form.
#[cfg(feature = "handlers")]
pub(crate) async fn client_call(
    world: &dyn World,
    call: ClientCall,
) -> Result<ClientResult, WorldError> {
    match call {
        ClientCall::RunsList(input) => world.runs().list(input).await.map(ClientResult::Runs),
        ClientCall::RunsSetAttributes(input) => world
            .runs()
            .set_attributes(input)
            .await
            .map(ClientResult::Attributes),
        ClientCall::RunsDeleteDataMany(input) => world
            .runs()
            .delete_data_many(input)
            .await
            .map(ClientResult::DeletedData),
        ClientCall::StepsGet(input) => world
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::Step(Box::new(x))),
        ClientCall::StepsList(input) => world.steps().list(input).await.map(ClientResult::Steps),
        ClientCall::EventsListByCorrelationId(input) => world
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::CorrelatedEvents),
        ClientCall::HooksGet(input) => world
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::Hook(Box::new(x))),
        ClientCall::HooksList(input) => world.hooks().list(input).await.map(ClientResult::Hooks),
        ClientCall::StreamsClose(input) => world
            .streams()
            .close(input)
            .await
            .map(|()| ClientResult::Done),
        ClientCall::StreamsGetChunks(input) => world
            .streams()
            .get_chunks(input)
            .await
            .map(ClientResult::StreamChunks),
        ClientCall::StreamsGetInfo(input) => world
            .streams()
            .get_info(input)
            .await
            .map(ClientResult::StreamInfo),
        ClientCall::StreamsList(input) => world
            .streams()
            .list(input)
            .await
            .map(ClientResult::StreamNames),
        ClientCall::AnalyticsRunsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsRun(Box::new(x))),
        ClientCall::AnalyticsRunsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .list(input)
            .await
            .map(ClientResult::AnalyticsRuns),
        ClientCall::AnalyticsAttributesList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .attributes()
            .list(input)
            .await
            .map(ClientResult::AnalyticsAttributes),
        ClientCall::AnalyticsStepsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsStep(Box::new(x))),
        ClientCall::AnalyticsStepsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .list(input)
            .await
            .map(ClientResult::AnalyticsSteps),
        ClientCall::AnalyticsEventsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsEvent(Box::new(x))),
        ClientCall::AnalyticsEventsGetMany(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get_many(input)
            .await
            .map(ClientResult::AnalyticsEventsByIds),
        ClientCall::AnalyticsEventsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsEventsListByCorrelationId(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsHooksGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsHook(Box::new(x))),
        ClientCall::AnalyticsHooksList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .list(input)
            .await
            .map(ClientResult::AnalyticsHooks),
        ClientCall::AnalyticsWaitsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsWait(Box::new(x))),
        ClientCall::AnalyticsWaitsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .list(input)
            .await
            .map(ClientResult::AnalyticsWaits),
    }
}

/// Serves a World's namespaces from a type's protocol calls: its inherent
/// `dispatch(WorldCall)`, `dispatch_client(ClientCall)` and
/// `hook_by_token(HooksGetByTokenInput)`. It implements the namespaces and
/// [`Storage`] and [`Streamer`], whose accessors return the World itself.
///
/// The optional members keep their defaults unless named, in this order,
/// each with an inherent method of the member's signature that serves it:
/// `write_session` (a plain function, `Streams::create_write_session`),
/// `get_many` (`Runs::get_many`), `wait_for_terminal_status`
/// (`Runs::wait_for_terminal_status`), `cancel_many` (`Runs::cancel_many`),
/// `subscribe` (`Events::subscribe`) and `following_chunks` (which takes
/// the input by value and always answers, `Streams::get_following_chunks`),
/// such as `serve_namespaces!(MyWorld, wait_for_terminal_status = wait_run)`.
///
/// Naming `get_many`, `cancel_many` or `subscribe` sets the matching flag
/// of the World's features, `get_many`, `cancel_many` or `events_feed`,
/// which [`namespace_accessors`] reports. A World that serves the member
/// only when its backend does, as the Remote World does, names it with
/// `if listed`, such as `get_many = get_runs if listed`: the flag is then
/// the one its `base_features` report.
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
macro_rules! serve_namespaces {
    (
        $world:ty
        $(, write_session = $write_session:ident)?
        $(, get_many = $get_many:ident $(if $get_many_listed:ident)?)?
        $(, wait_for_terminal_status = $wait_for_terminal_status:ident)?
        $(, cancel_many = $cancel_many:ident $(if $cancel_many_listed:ident)?)?
        $(, subscribe = $subscribe:ident $(if $subscribe_listed:ident)?)?
        $(, following_chunks = $following_chunks:ident)?
    ) => {
        impl $world {
            /// `features` with the flags of the batch and feed members this
            /// World's namespaces serve.
            fn served_features(
                &self,
                features: crate::worlds::Features,
            ) -> crate::worlds::Features {
                crate::worlds::Features {
                    get_many: crate::worlds::served_flag!(
                        $($get_many $(if $get_many_listed, features.get_many)?)?
                    ),
                    cancel_many: crate::worlds::served_flag!(
                        $($cancel_many $(if $cancel_many_listed, features.cancel_many)?)?
                    ),
                    events_feed: crate::worlds::served_flag!(
                        $($subscribe $(if $subscribe_listed, features.events_feed)?)?
                    ),
                    ..features
                }
            }
        }
        impl crate::worlds::Storage for $world {
            fn runs(&self) -> &dyn crate::worlds::Runs {
                self
            }
            fn steps(&self) -> &dyn crate::worlds::Steps {
                self
            }
            fn events(&self) -> &dyn crate::worlds::Events {
                self
            }
            fn hooks(&self) -> &dyn crate::worlds::Hooks {
                self
            }
        }
        impl crate::worlds::Streamer for $world {
            fn streams(&self) -> &dyn crate::worlds::Streams {
                self
            }
        }
        impl crate::worlds::Runs for $world {
            $(
                fn get_many(
                    &self,
                    input: crate::worlds::RunsGetManyInput,
                ) -> crate::worlds::BoxFuture<
                    '_,
                    Result<Vec<Option<crate::worlds::Run>>, crate::worlds::WorldError>,
                > {
                    self.$get_many(input)
                }
            )?
            $(
                fn wait_for_terminal_status(
                    &self,
                    input: crate::worlds::RunsWaitForTerminalStatusInput,
                ) -> crate::worlds::BoxFuture<
                    '_,
                    Result<crate::worlds::Run, crate::worlds::WorldError>,
                > {
                    self.$wait_for_terminal_status(input)
                }
            )?
            $(
                fn cancel_many(
                    &self,
                    input: crate::worlds::RunsCancelManyInput,
                ) -> crate::worlds::BoxFuture<
                    '_,
                    Result<crate::worlds::BulkCancelWorkflowRunsResult, crate::worlds::WorldError>,
                > {
                    self.$cancel_many(input)
                }
            )?
            fn get(
                &self,
                input: crate::worlds::RunsGetInput,
            ) -> crate::worlds::BoxFuture<'_, Result<crate::worlds::Run, crate::worlds::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::RunsGet(input))
                        .await?
                    {
                        crate::worlds::WorldResult::Run(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("runs.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::RunsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::Run>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::RunsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Runs(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("runs.list")),
                    }
                })
            }
            fn set_attributes(
                &self,
                input: crate::worlds::RunsSetAttributesInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<std::collections::BTreeMap<String, String>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::RunsSetAttributes(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Attributes(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("runs.setAttributes")),
                    }
                })
            }
            fn delete_data_many(
                &self,
                input: crate::worlds::RunsDeleteDataManyInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::DeleteRunsDataResult, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::RunsDeleteDataMany(input))
                        .await?
                    {
                        crate::worlds::ClientResult::DeletedData(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("runs.deleteDataMany")),
                    }
                })
            }
        }
        impl crate::worlds::Steps for $world {
            fn get(
                &self,
                input: crate::worlds::StepsGetInput,
            ) -> crate::worlds::BoxFuture<'_, Result<crate::worlds::Step, crate::worlds::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StepsGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Step(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("steps.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::StepsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::Step>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StepsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Steps(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("steps.list")),
                    }
                })
            }
        }
        impl crate::worlds::Events for $world {
            $(
                fn subscribe(
                    &self,
                    input: crate::worlds::EventsSubscribeInput,
                ) -> crate::worlds::BoxFuture<
                    '_,
                    Result<Option<crate::worlds::EventFeed>, crate::worlds::WorldError>,
                > {
                    self.$subscribe(input)
                }
            )?
            fn create(
                &self,
                input: crate::worlds::EventsCreateInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::EventResult, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::EventsCreate(Box::new(input)))
                        .await?
                    {
                        crate::worlds::WorldResult::Event(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("events.create")),
                    }
                })
            }
            fn create_batch(
                &self,
                input: crate::worlds::EventsCreateBatchInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::EventBatchResult, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::EventsCreateBatch(input))
                        .await?
                    {
                        crate::worlds::WorldResult::EventBatch(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("events.createBatch")),
                    }
                })
            }
            fn get(
                &self,
                input: crate::worlds::EventsGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::EventResult, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::EventsGet(input))
                        .await?
                    {
                        crate::worlds::WorldResult::Event(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("events.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::EventsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::EventListResponse, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::EventsList(input))
                        .await?
                    {
                        crate::worlds::WorldResult::Events(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("events.list")),
                    }
                })
            }
            fn list_by_correlation_id(
                &self,
                input: crate::worlds::EventsListByCorrelationIdInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::Event>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::EventsListByCorrelationId(input))
                        .await?
                    {
                        crate::worlds::ClientResult::CorrelatedEvents(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("events.listByCorrelationId")),
                    }
                })
            }
        }
        impl crate::worlds::Hooks for $world {
            fn get(
                &self,
                input: crate::worlds::HooksGetInput,
            ) -> crate::worlds::BoxFuture<'_, Result<crate::worlds::Hook, crate::worlds::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::HooksGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Hook(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("hooks.get")),
                    }
                })
            }
            fn get_by_token(
                &self,
                input: crate::worlds::HooksGetByTokenInput,
            ) -> crate::worlds::BoxFuture<'_, Result<crate::worlds::Hook, crate::worlds::WorldError>>
            {
                let resolve = input.resolve_data;
                Box::pin(async move {
                    let mut hook = self.hook_by_token(input).await?;
                    if resolve == crate::worlds::ResolveData::None {
                        hook.strip_data();
                    }
                    Ok(hook)
                })
            }
            fn list(
                &self,
                input: crate::worlds::HooksListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::Hook>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::HooksList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Hooks(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("hooks.list")),
                    }
                })
            }
        }
        impl crate::worlds::Streams for $world {
            fn write_multi(
                &self,
                input: crate::worlds::StreamsWriteMultiInput,
            ) -> crate::worlds::BoxFuture<'_, Result<(), crate::worlds::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::StreamsWriteMulti(input))
                        .await?
                    {
                        crate::worlds::WorldResult::Done => Ok(()),
                        _ => Err(crate::worlds::unexpected("streams.writeMulti")),
                    }
                })
            }
            fn close(
                &self,
                input: crate::worlds::StreamsCloseInput,
            ) -> crate::worlds::BoxFuture<'_, Result<(), crate::worlds::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StreamsClose(input))
                        .await?
                    {
                        crate::worlds::ClientResult::Done => Ok(()),
                        _ => Err(crate::worlds::unexpected("streams.close")),
                    }
                })
            }
            fn get_chunks(
                &self,
                input: crate::worlds::StreamsGetChunksInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::StreamChunksResponse, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StreamsGetChunks(input))
                        .await?
                    {
                        crate::worlds::ClientResult::StreamChunks(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("streams.getChunks")),
                    }
                })
            }
            $(
                fn get_following_chunks(
                    &self,
                    input: &crate::worlds::StreamsGetChunksInput,
                ) -> Option<
                    crate::worlds::BoxFuture<
                        '_,
                        Result<crate::worlds::StreamChunksResponse, crate::worlds::WorldError>,
                    >,
                > {
                    Some(self.$following_chunks(input.clone()))
                }
            )?
            fn get_info(
                &self,
                input: crate::worlds::StreamsGetInfoInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::StreamInfoResponse, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StreamsGetInfo(input))
                        .await?
                    {
                        crate::worlds::ClientResult::StreamInfo(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("streams.getInfo")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::StreamsListInput,
            ) -> crate::worlds::BoxFuture<'_, Result<Vec<String>, crate::worlds::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::StreamsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::StreamNames(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("streams.list")),
                    }
                })
            }
            $(
                fn create_write_session(
                    &self,
                    input: crate::worlds::StreamsCreateWriteSessionInput,
                ) -> crate::worlds::BoxFuture<
                    '_,
                    Result<
                        Option<Box<dyn crate::worlds::StreamWriteSession>>,
                        crate::worlds::WorldError,
                    >,
                > {
                    Box::pin(std::future::ready(Ok(self.$write_session(input))))
                }
            )?
        }
        impl crate::worlds::WorldLocks for $world {
            fn tick(
                &self,
                input: crate::worlds::LocksTickInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::LockTickResult, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::worlds::WorldCall::LocksTick(input))
                        .await?
                    {
                        crate::worlds::WorldResult::LockTick(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("locks.tick")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsRuns for $world {
            fn get(
                &self,
                input: crate::worlds::AnalyticsRunsGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::AnalyticsRun, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsRunsGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsRun(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("analytics.runs.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::AnalyticsRunsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsRun>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsRunsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsRuns(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.runs.list")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsAttributes for $world {
            fn list(
                &self,
                input: crate::worlds::AnalyticsAttributesListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<
                    crate::worlds::PaginatedResponse<crate::worlds::AnalyticsAttributeKey>,
                    crate::worlds::WorldError,
                >,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsAttributesList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsAttributes(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.attributes.list")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsSteps for $world {
            fn get(
                &self,
                input: crate::worlds::AnalyticsStepsGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::AnalyticsStep, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsStepsGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsStep(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("analytics.steps.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::AnalyticsStepsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsStep>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsStepsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsSteps(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.steps.list")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsEvents for $world {
            fn get(
                &self,
                input: crate::worlds::AnalyticsEventsGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::AnalyticsEvent, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsEventsGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsEvent(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("analytics.events.get")),
                    }
                })
            }
            fn get_many(
                &self,
                input: crate::worlds::AnalyticsEventsGetManyInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<Vec<crate::worlds::AnalyticsEvent>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsEventsGetMany(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsEventsByIds(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.events.getMany")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::AnalyticsEventsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsEvent>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsEventsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsEvents(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.events.list")),
                    }
                })
            }
            fn list_by_correlation_id(
                &self,
                input: crate::worlds::AnalyticsEventsListByCorrelationIdInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsEvent>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(
                            crate::worlds::ClientCall::AnalyticsEventsListByCorrelationId(input),
                        )
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsEvents(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.events.listByCorrelationId")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsHooks for $world {
            fn get(
                &self,
                input: crate::worlds::AnalyticsHooksGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::AnalyticsHook, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsHooksGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsHook(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("analytics.hooks.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::AnalyticsHooksListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsHook>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsHooksList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsHooks(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.hooks.list")),
                    }
                })
            }
        }
        impl crate::worlds::AnalyticsWaits for $world {
            fn get(
                &self,
                input: crate::worlds::AnalyticsWaitsGetInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::AnalyticsWait, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsWaitsGet(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsWait(out) => Ok(*out),
                        _ => Err(crate::worlds::unexpected("analytics.waits.get")),
                    }
                })
            }
            fn list(
                &self,
                input: crate::worlds::AnalyticsWaitsListInput,
            ) -> crate::worlds::BoxFuture<
                '_,
                Result<crate::worlds::PaginatedResponse<crate::worlds::AnalyticsWait>, crate::worlds::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::worlds::ClientCall::AnalyticsWaitsList(input))
                        .await?
                    {
                        crate::worlds::ClientResult::AnalyticsWaits(out) => Ok(out),
                        _ => Err(crate::worlds::unexpected("analytics.waits.list")),
                    }
                })
            }
        }
        impl crate::worlds::Analytics for $world {
            fn runs(&self) -> &dyn crate::worlds::AnalyticsRuns {
                self
            }
            fn attributes(&self) -> &dyn crate::worlds::AnalyticsAttributes {
                self
            }
            fn steps(&self) -> &dyn crate::worlds::AnalyticsSteps {
                self
            }
            fn events(&self) -> &dyn crate::worlds::AnalyticsEvents {
                self
            }
            fn hooks(&self) -> &dyn crate::worlds::AnalyticsHooks {
                self
            }
            fn waits(&self) -> &dyn crate::worlds::AnalyticsWaits {
                self
            }
        }
    };
}
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use serve_namespaces;

/// The flag of a batch or feed member [`serve_namespaces`] was given: off
/// when it was not named, on when it was, and the given flag when it was
/// named `if listed`.
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
macro_rules! served_flag {
    () => {
        false
    };
    ($method:ident) => {
        true
    };
    ($method:ident if $listed:ident, $flag:expr) => {
        $flag
    };
}
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use served_flag;

/// The features and the lock and analytics accessors of a World whose
/// type serves its namespaces with [`serve_namespaces`]. Its features are
/// those of its inherent `base_features()`, with the flags of the batch and
/// feed members its namespaces serve, so a World can't serve one without
/// listing it.
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
macro_rules! namespace_accessors {
    () => {
        fn features(&self) -> crate::worlds::Features {
            self.served_features(self.base_features())
        }
        fn locks(&self) -> Option<&dyn crate::worlds::WorldLocks> {
            crate::worlds::World::capabilities(self)
                .lock_ticks
                .then_some(self as _)
        }
        fn analytics(&self) -> Option<&dyn crate::worlds::Analytics> {
            crate::worlds::World::features(self)
                .analytics
                .then_some(self as _)
        }
        fn get_encryption_key_for_run(
            &self,
            input: crate::worlds::RunsGetEncryptionKeyInput,
        ) -> crate::worlds::BoxFuture<
            '_,
            Result<Option<crate::worlds::Payload>, crate::worlds::WorldError>,
        > {
            Box::pin(async move {
                match self
                    .dispatch(crate::worlds::WorldCall::RunsGetEncryptionKey(input))
                    .await?
                {
                    crate::worlds::WorldResult::EncryptionKey(out) => Ok(out),
                    _ => Err(crate::worlds::unexpected("runs.getEncryptionKey")),
                }
            })
        }
    };
}
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use namespace_accessors;

/// The queue calls of a World whose type serves its namespaces with
/// [`serve_namespaces`], made with its inherent `dispatch(WorldCall)`, for
/// its [`Queue`] implementation.
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
macro_rules! queue_calls {
    () => {
        fn queue(
            &self,
            input: crate::worlds::QueueInput,
        ) -> crate::worlds::BoxFuture<
            '_,
            Result<crate::worlds::QueueResult, crate::worlds::WorldError>,
        > {
            Box::pin(async move {
                match self
                    .dispatch(crate::worlds::WorldCall::Queue(Box::new(input)))
                    .await?
                {
                    crate::worlds::WorldResult::Queued(result) => Ok(result),
                    _ => Err(crate::worlds::unexpected("queue.queue")),
                }
            })
        }
        fn queue_batch(
            &self,
            input: crate::worlds::QueueBatchInput,
        ) -> crate::worlds::BoxFuture<
            '_,
            Result<Vec<crate::worlds::QueueBatchResult>, crate::worlds::WorldError>,
        > {
            Box::pin(async move {
                match self
                    .dispatch(crate::worlds::WorldCall::QueueBatch(input.clone()))
                    .await
                {
                    Ok(crate::worlds::WorldResult::QueuedBatch(results)) => Ok(results),
                    Ok(_) => Err(crate::worlds::unexpected("queue.queueBatch")),
                    Err(error) if error.code == crate::worlds::WorldErrorCode::Unimplemented => {
                        Ok(crate::worlds::queue_each(self, input).await)
                    }
                    Err(error) => Err(error),
                }
            })
        }
    };
}
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use queue_calls;

/// Queues a batch's messages one at a time.
pub(crate) async fn queue_each<W: Queue + ?Sized>(
    world: &W,
    input: QueueBatchInput,
) -> Vec<QueueBatchResult> {
    let mut results = Vec::with_capacity(input.items.len());
    for item in input.items {
        let message = QueueInput {
            queue_name: input.queue_name.clone(),
            message: item.message,
            opts: item.opts,
        };
        results.push(world.queue(message).await);
    }
    results
}
