use crate::chat::egui::Key;
use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::App;
use image::GenericImageView;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::Password;
use rust_roveri_api::UserName;
use rust_roveri_api::{ContentName, FloodId, GuiMessage};
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

#[derive(Clone)]
enum ChatState {
    Signup(SignupPage),
    Login(LoginPage),
    Clients(ClientsPage),
    Chat(ChatPage),
}

#[derive(Clone)]
enum ChatEvent {
    SetState(ChatState),
    Signup(NodeId, UserName, Password),
    Login(NodeId, UserName, Password),
    SendMessage(NodeId, UserName, String),
    Error(String),
}

type ChatEvents = CircularBuffer<ChatEvent>;

pub struct Chat {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    events: ChatEvents,
    state: ChatState,

    // Error message
    error: String,
    error_show: bool,
}

const BUFFER_LEN: usize = 1024;

impl Chat {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            state: ChatState::Login(LoginPage::default()),
            //state: ChatState::Chat(ChatPage::new(
            //    0,
            //    "giovanni".to_string(),
            //    "marco".to_string(),
            //)),
            events: CircularBuffer::new(BUFFER_LEN),
            error: String::new(),
            error_show: false,
        }
    }

    fn send_register_request(&mut self, server: NodeId, username: UserName, password: Password) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Register(username, password)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events.add(ChatEvent::Error("Unexpected".to_string()));
        }
    }

    fn send_login_request(&mut self, server: NodeId, username: UserName, password: Password) {
        if let Ok(bytes) = to_allocvec(&ChatRequest::Login(username, password)) {
            self.message_sender.send((server, bytes));
        } else {
            self.events.add(ChatEvent::Error("Unexpected".to_string()));
        }
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) {
        if let Ok(response) = from_bytes::<ChatResponse>(&response) {
            match response {
                ChatResponse::ClientList(username, clients) => match &mut self.state {
                    ChatState::Clients(page) => page.set_clients(clients),
                    _ => {
                        self.events
                            .add(ChatEvent::SetState(ChatState::Clients(ClientsPage::new(
                                server, username, clients,
                            ))));
                    }
                },

                ChatResponse::RegisterFailure(username) => {
                    self.events.add(ChatEvent::Error(format!(
                        "Could not sign up with user {}",
                        username
                    )));
                }

                ChatResponse::LoginFailure(username) => {
                    self.events.add(ChatEvent::Error(format!(
                        "Could not log in with user {}",
                        username
                    )));
                }

                ChatResponse::LogoutFailure(username) => {
                    self.events.add(ChatEvent::Error(format!(
                        "Could not log out with user {}",
                        username
                    )));
                }

                ChatResponse::LogoutSuccess(username) => {
                    self.events
                        .add(ChatEvent::SetState(ChatState::Login(LoginPage::default())));
                }

                ChatResponse::Message(_username, message) => {
                    if let ChatState::Chat(page) = &mut self.state {
                        page.receive_message(message);
                    }
                }

                ChatResponse::MessageFailure(message) => {
                    self.events.add(ChatEvent::Error(message));
                }

                ChatResponse::InternalServerError(message) => {
                    self.events.add(ChatEvent::Error(message));
                }
            }
        } else {
            self.events.add(ChatEvent::Error(format!(
                "Malformed response received by <NodeId> {}",
                server
            )));
        }
    }
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw page
        match &mut self.state {
            ChatState::Signup(page) => page.ui(&mut self.events, ctx),
            ChatState::Login(page) => page.ui(&mut self.events, ctx),
            ChatState::Clients(page) => page.ui(&mut self.events, ctx),
            ChatState::Chat(page) => page.ui(&mut self.events, ctx),
        }

        // Draw alert
        if self.error_show {
            egui::Window::new("Error")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, egui::vec2(0.0, 0.0))
                .show(ctx, |ui| {
                    ui.label(&self.error);
                    if ui.button("Ok").clicked() {
                        self.error_show = false;
                    }
                });
        }

        // Handle events
        while let Ok(event) = self.events.remove() {
            match event {
                ChatEvent::Signup(server, username, password) => {
                    self.send_register_request(server, username, password);
                }
                ChatEvent::Login(server, username, password) => {
                    self.send_login_request(server, username, password);
                }
                ChatEvent::SendMessage(server, username, message) => {
                    if let Ok(bytes) = to_allocvec(&ChatRequest::Message(username, message.clone()))
                    {
                        self.message_sender.send((server, bytes));
                    }
                }
                ChatEvent::Error(message) => {
                    self.error = message;
                    self.error_show = true;
                }
                ChatEvent::SetState(state) => {
                    self.state = state;
                }
            }
        }

        if let Ok((server, response)) = self.message_receiver.try_recv() {
            self.handle_response(server, response);
        }
    }
}

#[derive(Clone)]
struct SignupPage {
    server: String,
    username: String,
    password: String,
    loading: bool,
}

impl SignupPage {
    fn new() -> Self {
        Self {
            server: String::new(),
            username: String::new(),
            password: String::new(),
            loading: false,
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Sign up to a chat server");

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.server);
                ui.label("<NodeId>");
            });

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.username);
                ui.label("<UserName>");
            });

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.password);
                ui.label("<Password>");
            });

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Sign up").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    events.add(ChatEvent::Signup(
                        server,
                        self.username.clone(),
                        self.password.clone(),
                    ));
                    self.loading = true;
                } else {
                    events.add(ChatEvent::Error(format!(
                        "{} is not a <NodeId>",
                        self.server
                    )));
                }
            }

            if ui.link("Or log in").clicked() {
                events.add(ChatEvent::SetState(ChatState::Login(LoginPage::new())));
            }

            if self.loading {
                ui.spinner();
            }
        });
    }
}

#[derive(Clone, Default)]
struct LoginPage {
    server: String,
    username: String,
    password: String,
    loading: bool,
}

impl LoginPage {
    fn new() -> Self {
        Self {
            server: String::new(),
            username: String::new(),
            password: String::new(),
            loading: false,
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Log into a chat server");

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.server);
                ui.label("<NodeId>");
            });

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.username);
                ui.label("<UserName>");
            });

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.password);
                ui.label("<Password>");
            });

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Login").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    events.add(ChatEvent::Login(
                        server,
                        self.username.clone(),
                        self.password.clone(),
                    ));
                    self.loading = true;
                } else {
                    events.add(ChatEvent::Error(format!(
                        "{} is not a <NodeId>",
                        self.server
                    )));
                }
            }

            if ui.link("Or sign up").clicked() {
                events.add(ChatEvent::SetState(ChatState::Signup(SignupPage::new())));
            }

            if self.loading {
                ui.spinner();
            }
        });
    }
}

#[derive(Clone)]
struct ClientsPage {
    server: NodeId,
    username: UserName,
    clients: Vec<UserName>,
}

impl ClientsPage {
    fn new(server: NodeId, username: UserName, clients: Vec<UserName>) -> Self {
        Self {
            server,
            username,
            clients,
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(format!("Client list for server {}", self.server));
            for client in self.clients.iter() {
                if ui.link(client).clicked() {
                    events.add(ChatEvent::SetState(ChatState::Chat(ChatPage::new(
                        self.server,
                        self.username.clone(),
                        client.clone(),
                    ))));
                }
            }
        });
    }

    fn set_clients(&mut self, clients: Vec<UserName>) {
        self.clients = clients;
    }
}

#[derive(Clone)]
struct Message {
    me: bool,
    content: String,
}

#[derive(Clone)]
struct ChatPage {
    server: NodeId,
    src: UserName,
    dst: UserName,
    messages: Vec<Message>,
    message: String,
}

impl ChatPage {
    fn new(server: NodeId, src: UserName, dst: UserName) -> Self {
        Self {
            server,
            src,
            dst,
            messages: Vec::new(),
            message: String::new(),
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(&self.dst);
            ui.vertical(|ui| {
                for message in self.messages.iter() {
                    if message.me {
                        ui.label(format!("Me: {}", &message.content));
                    } else {
                        ui.colored_label(egui::Color32::GRAY, &message.content);
                    }
                }
            });
        });

        egui::TopBottomPanel::bottom("Message")
            //.resizable(true)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.text_edit_singleline(&mut self.message);
                    let send = ui.button("Send");
                    if self.message.len() > 0
                        && (ctx.input(|i| i.key_pressed(Key::Enter)) || send.clicked())
                    {
                        events.add(ChatEvent::SendMessage(
                            self.server,
                            self.dst.clone(),
                            self.message.clone(),
                        ));
                        self.messages.push(Message {
                            me: true,
                            content: self.message.clone(),
                        });
                    }
                });
            });
    }

    fn receive_message(&mut self, content: String) {
        self.messages.push(Message { me: false, content });
    }

    fn send_message(&mut self, content: String) {
        self.messages.push(Message { me: true, content });
    }
}
