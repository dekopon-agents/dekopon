use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn direct_messages_keep_the_senders_github_login() {
    use dekopon_core::github::GithubLogin;
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            principal_listing("alice")
                .with_github_login(Some(GithubLogin::new("alice-dev").unwrap())),
        ],
    )
    .await;
    let models = ModelScript::new([answer("ok")]);
    run_session(
        runner(broker, Arc::clone(&models), 4),
        journal_route(),
        message("my PRs?"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let prompt = models.prompt(0);
    assert_eq!(
        prompt.last().unwrap().1,
        "[gateway: authenticated participant: alice, GitHub login: alice-dev]\nmy PRs?"
    );
}
