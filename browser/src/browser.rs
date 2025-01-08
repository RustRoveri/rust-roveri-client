use crate::browser::egui::CentralPanel;
use crate::browser::egui::Color32;
use crate::browser::egui::Image;
use crate::browser::egui::Key;
use crate::browser::egui::Label;
use crate::browser::egui::Pos2;
use crate::browser::egui::RichText;
use crate::browser::egui::TextureHandle;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use image::GenericImageView;
use image::ImageReader;
use log::info;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use regex::Regex;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentId;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentName, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

use crate::undo_stack::UndoStack;

#[derive(Clone)]
enum BrowserState {
    Idle(IdlePage),
    Loading(LoadingPage),
    Error(ErrorPage),
    List(ListPage),
    TextContent(TextPage),
    ImageContent(ImagePage),
    AudioContent(AudioPage),
}

type Query = String;

#[derive(Clone)]
enum BrowserEvent {
    Visit(Query),
    SetState(BrowserState),
}

type BrowserEvents = CircularBuffer<BrowserEvent>;

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    query: Query,
    state: BrowserState,
    events: BrowserEvents,
    undo_stack: UndoStack,
}

const BUFFER_LEN: usize = 1024;

impl Browser {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            query: String::new(),
            state: BrowserState::Idle(IdlePage::new()),
            events: CircularBuffer::new(BUFFER_LEN),
            undo_stack: UndoStack::new(),
        }
    }

    fn send_request(&mut self) -> BrowserState {
        if self.query.is_empty() {
            return BrowserState::Idle(IdlePage::new());
        }

        let Some((id, address)) = self.query.split_once('/') else {
            return BrowserState::Error(ErrorPage::new(
                "Malformed address, the address should be formatted like this <NodeId>/<ContentName>"
                .to_string(),
            ));
        };

        let Ok(id) = id.parse::<u8>() else {
            return BrowserState::Error(ErrorPage::new(format!("{} is not a <NodeId>", id)));
        };

        let Ok(address) = to_allocvec(address) else {
            return BrowserState::Error(ErrorPage::new(
                "Could not serialize the specified <ContentName>".to_string(),
            ));
        };

        self.message_sender.send((id, address));
        BrowserState::Loading(LoadingPage::new())
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) -> BrowserState {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            match response {
                ContentResponse::List(names) => BrowserState::List(ListPage::new(server, names)),
                ContentResponse::Content(name, content_type, bytes) => match content_type {
                    ContentType::Text => self.handle_text_response(server, name, bytes),
                    ContentType::Image => self.handle_image_response(name, bytes),
                    ContentType::Audio => self.handle_audio_response(name, bytes),
                },
                ContentResponse::ContentNotFound(name) => {
                    BrowserState::Error(ErrorPage::new(format!("Content {} not found", name)))
                }
            }
        } else {
            BrowserState::Error(ErrorPage::new(format!(
                "Malformed response received by <NodeId> {}",
                server
            )))
        }
    }

    fn handle_text_response(
        &self,
        server: NodeId,
        name: ContentName,
        bytes: Vec<u8>,
    ) -> BrowserState {
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        let re = Regex::new(r"\[(\d+/\S+)\]").unwrap();
        let mut tokens = Vec::new();
        let mut start = 0;
        for caps in re.captures_iter(&text) {
            if let Some(needle) = caps.get(1) {
                tokens.push(Token::Text(text[start..needle.start() - 1].to_string()));
                tokens.push(Token::Link(needle.as_str().to_string()));
                start = needle.end() + 1;
            }
        }
        tokens.push(Token::Text(text[start..].to_string()));
        BrowserState::TextContent(TextPage::new(server, name, tokens))
    }

    fn handle_image_response(&self, name: ContentName, bytes: Vec<u8>) -> BrowserState {
        let image = image::load_from_memory(&bytes).unwrap();
        let size = [image.width() as usize, image.height() as usize];
        let pixels = image.to_rgba8().into_raw();
        let color_image = egui::ColorImage::from_rgba_unmultiplied(size, &pixels);
        BrowserState::ImageContent(ImagePage::new(name, color_image))
    }

    fn handle_audio_response(&self, name: ContentName, bytes: Vec<u8>) -> BrowserState {
        todo!()
    }
}

impl App for Browser {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw search bar
        egui::TopBottomPanel::top("Search bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                if ui.button("Prev").clicked() {
                    if let Some(query) = self.undo_stack.prev() {
                        self.events.add(BrowserEvent::Visit(query));
                    }
                }

                if ui.button("Next").clicked() {
                    if let Some(query) = self.undo_stack.next() {
                        self.events.add(BrowserEvent::Visit(query));
                    }
                }

                ui.text_edit_singleline(&mut self.query);
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    let state = self.send_request();
                    self.events.add(BrowserEvent::SetState(state));
                    self.undo_stack.push(self.query.clone());
                }
            });
        });

        // Draw main page
        match &mut self.state {
            BrowserState::Idle(page) => page.ui(&mut self.events, ctx),
            BrowserState::Loading(page) => page.ui(&mut self.events, ctx),
            BrowserState::Error(page) => page.ui(&mut self.events, ctx),
            BrowserState::List(page) => page.ui(&mut self.events, ctx),
            BrowserState::TextContent(page) => page.ui(&mut self.events, ctx),
            BrowserState::ImageContent(page) => page.ui(&mut self.events, ctx),
            _ => {
                self.events
                    .add(BrowserEvent::SetState(BrowserState::Error(ErrorPage::new(
                        "The content that is trying to be displayed is not yet supported"
                            .to_string(),
                    ))));
            }
        };

        // Try to read messages (add state to queue to maintain the same order)
        if let Ok((server, response)) = self.message_receiver.try_recv() {
            let state = self.handle_response(server, response);
            self.events.add(BrowserEvent::SetState(state));
        }

        // Apply changes
        while let Ok(event) = self.events.remove() {
            match event {
                BrowserEvent::Visit(query) => {
                    self.query = query;
                    self.state = self.send_request();
                }
                BrowserEvent::SetState(state) => {
                    self.state = state;
                }
            }
        }
    }
}

#[derive(Clone)]
struct IdlePage {}

impl IdlePage {
    fn new() -> Self {
        Self {}
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Welcome");
        });
    }
}

#[derive(Clone)]
struct LoadingPage {}

impl LoadingPage {
    fn new() -> Self {
        Self {}
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.spinner();
        });
    }
}

#[derive(Clone)]
struct ErrorPage {
    message: String,
}

impl ErrorPage {
    fn new(message: String) -> Self {
        Self { message }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Error");
            ui.label(self.message.clone());
        });
    }
}

#[derive(Clone)]
struct ListPage {
    server: NodeId,
    names: Vec<ContentName>,
}

impl ListPage {
    fn new(server: NodeId, names: Vec<ContentName>) -> Self {
        Self { server, names }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            for name in self.names.iter() {
                if ui.link(name).clicked() {
                    events.add(BrowserEvent::Visit(query(self.server, name)));
                }
            }
        });
    }
}

#[derive(Clone)]
struct TextPage {
    server: NodeId,
    name: ContentName,
    tokens: Vec<Token>,
}

#[derive(Clone)]
enum Token {
    Text(String),
    Link(String),
}

impl TextPage {
    fn new(server: NodeId, name: ContentName, tokens: Vec<Token>) -> Self {
        Self {
            server,
            name,
            tokens,
        }
    }

    fn ui(&self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal_wrapped(|ui| {
                self.tokens.iter().for_each(|token| {
                    match token {
                        Token::Text(text) => {
                            ui.label(text);
                        }
                        Token::Link(link) => {
                            if ui.link(link).clicked() {
                                events.add(BrowserEvent::Visit(link.clone()));
                            }
                        }
                    };
                });
            });
        });
    }
}

#[derive(Clone)]
struct ImagePage {
    name: ContentName,
    image: egui::ColorImage,
    texture: Option<egui::TextureHandle>,
}

impl ImagePage {
    fn new(name: ContentName, image: egui::ColorImage) -> Self {
        Self {
            name,
            image,
            texture: None,
        }
    }

    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        if self.texture.is_none() {
            self.texture = Some(ctx.load_texture(
                "Image",
                self.image.clone(),
                egui::TextureOptions::default(),
            ));
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            if let Some(texture) = &self.texture {
                ui.image(texture);
            }
        });
    }
}

#[derive(Clone)]
struct AudioPage {
    server: NodeId,
}

fn query(server: NodeId, address: &ContentName) -> Query {
    format!("{}/{}", server, address)
}
