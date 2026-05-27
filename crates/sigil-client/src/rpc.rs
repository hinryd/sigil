#[cfg(test)]
mod tests {
    use crate::Client;

    #[test]
    fn client_constructs_without_server_dependency() {
        let client = Client::new("http://127.0.0.1:7878", None);
        assert_eq!(client.base_url(), "http://127.0.0.1:7878");
        assert!(client.token().is_none());
    }
}
