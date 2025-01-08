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
use rust_roveri_api::RegisterStatus;
use rust_roveri_api::UserName;
use rust_roveri_api::{ContentName, FloodId, GuiMessage};
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

enum ChatState {
    Home(HomePage),
    Chat(ChatPage),
    Error(ErrorPage),
    Connecting(ConnectingPage),
}

#[derive(Clone)]
enum ChatEvent {
    Register(NodeId, UserName),
    PushMessage(Message),
    Error(String),
    Home,
}

type ChatEvents = CircularBuffer<ChatEvent>;

pub struct Chat {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    events: ChatEvents,
    state: ChatState,
}

const BUFFER_LEN: usize = 1024;

impl Chat {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            state: ChatState::Home(HomePage::new()),
            events: CircularBuffer::new(BUFFER_LEN),
        }
    }

    fn send_register_request(&mut self, server: NodeId, username: UserName) -> ChatState {
        let Ok(bytes) = to_allocvec(&ChatRequest::Register(username)) else {
            return ChatState::Error(ErrorPage::new("Malformed username".to_string()));
        };

        self.message_sender.send((server, bytes));
        ChatState::Connecting(ConnectingPage::new())
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) -> ChatState {
        if let Ok(response) = from_bytes::<ChatResponse>(&response) {
            match response {
                ChatResponse::Register(status) => self.handle_register_response(server, status),
                _ => todo!(),
            }
        } else {
            ChatState::Error(ErrorPage::new(format!(
                "Malformed response received by <NodeId> {}",
                server
            )))
        }
    }

    fn handle_register_response(&self, server: NodeId, status: RegisterStatus) -> ChatState {
        match status {
            RegisterStatus::Success(username) => ChatState::Chat(ChatPage::new(server, username)),
            _ => todo!(),
        }
    }
}

impl App for Chat {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw page
        match &mut self.state {
            ChatState::Home(page) => page.ui(&mut self.events, ctx),
            ChatState::Chat(page) => {}
            ChatState::Error(page) => page.ui(&mut self.events, ctx),
            ChatState::Connecting(page) => {}
        }

        while let Ok(event) = self.events.remove() {
            match event {
                ChatEvent::Register(server, username) => {
                    self.send_register_request(server, username);
                }
                ChatEvent::PushMessage(message) => match &mut self.state {
                    ChatState::Chat(page) => page.receive_message(message),
                    _ => log::info!("Ignoring received message"),
                },
                _ => todo!(),
            }
        }
    }
}

struct HomePage {
    server: String,
    username: String,
}
impl HomePage {
    fn new() -> Self {
        Self {
            server: String::new(),
            username: String::new(),
        }
    }

    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Register to a chat server");

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.server);
                ui.label("<NodeId>");
            });

            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.username);
                ui.label("<UserName>");
            });

            if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Register").clicked() {
                if let Ok(server) = self.server.parse::<NodeId>() {
                    events.add(ChatEvent::Register(server, self.username.clone()));
                } else {
                    events.add(ChatEvent::Error(format!(
                        "{} is not a <NodeId>",
                        self.server
                    )));
                }
            }
        });
    }
}

#[derive(Clone)]
struct Message {
    author: UserName,
    content: String,
}
struct ChatPage {
    server: NodeId,
    username: UserName,
    messages: Vec<Message>,
}
impl ChatPage {
    fn new(server: NodeId, username: UserName) -> Self {
        Self {
            server,
            username,
            messages: Vec::new(),
        }
    }

    fn receive_message(&mut self, message: Message) {
        self.messages.push(message);
    }
}

struct ErrorPage {
    message: String,
}

impl ErrorPage {
    fn new(message: String) -> Self {
        Self { message }
    }
    fn ui(&mut self, events: &mut ChatEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Error");
            ui.label(&self.message);
            if ui.button("Ok").clicked() {
                events.add(ChatEvent::Home);
            }
        });
    }
}

struct ConnectingPage {}
impl ConnectingPage {
    fn new() -> Self {
        Self {}
    }
}
