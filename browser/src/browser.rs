use crate::browser::egui::Key;
use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use eframe::App;
use image::GenericImageView;
use postcard::{from_bytes, to_allocvec};
use regex::Regex;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::{ContentName, FloodId, GuiMessage};
use std::collections::VecDeque;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

use crate::undo_stack::UndoStack;

type Query = String;

enum BrowserEvent {
    Visit(Query),
    UndoStack(Query),
    SetPage(Box<dyn BrowserPage>),
}

type BrowserEvents = VecDeque<BrowserEvent>;

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    query: Query,
    page: Box<dyn BrowserPage>,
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
            page: IdlePage::new(),
            events: VecDeque::new(),
            undo_stack: UndoStack::new(),
        }
    }

    fn visit(&mut self) -> Box<dyn BrowserPage> {
        if self.query.is_empty() {
            IdlePage::new()
        } else if let Some((id, content)) = self.query.split_once('/') {
            let Ok(id) = id.parse::<NodeId>() else {
                return ErrorPage::new(format!(
                    "Malformed address, {} is not a valid <NodeId>",
                    id,
                ));
            };
            self.send_content_request(id, content.to_string())
        } else if let Ok(id) = self.query.parse::<NodeId>() {
            self.send_list_request(id)
        } else {
            ErrorPage::new(
                "Malformed address, the address should either be a <NodeId> or a <NodeId>/<ContentName>"
                .to_string(),
            )
        }
    }

    fn send_content_request(&mut self, id: NodeId, content: ContentName) -> Box<dyn BrowserPage> {
        let Ok(bytes) = to_allocvec(&ContentRequest::Content(content)) else {
            return ErrorPage::new("Could not serialize the specified <ContentName>".to_string());
        };

        self.message_sender.send((id, bytes));
        LoadingPage::new()
    }

    fn send_list_request(&mut self, id: NodeId) -> Box<dyn BrowserPage> {
        let Ok(bytes) = to_allocvec(&ContentRequest::List) else {
            return ErrorPage::new("Could not serialize the specified <ContentName>".to_string());
        };

        self.message_sender.send((id, bytes));
        LoadingPage::new()
    }

    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) -> Box<dyn BrowserPage> {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            match response {
                ContentResponse::List(names) => ListPage::new(server, names),
                ContentResponse::Content(name, content_type, bytes) => match content_type {
                    ContentType::Text => self.handle_text_response(server, name, bytes),
                    ContentType::Image => self.handle_image_response(name, bytes),
                    ContentType::Audio => self.handle_audio_response(name, bytes),
                },
                ContentResponse::ContentNotFound(name) => {
                    ErrorPage::new(format!("Content {} not found", name))
                }
                ContentResponse::InternalServerError(message) => {
                    ErrorPage::new(format!("Internal server error: {}", message))
                }
            }
        } else {
            ErrorPage::new(format!(
                "Malformed response received by <NodeId> {}",
                server
            ))
        }
    }

    fn handle_text_response(
        &self,
        server: NodeId,
        name: ContentName,
        bytes: Vec<u8>,
    ) -> Box<dyn BrowserPage> {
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
        TextPage::new(server, name, tokens)
    }

    fn handle_image_response(&self, name: ContentName, bytes: Vec<u8>) -> Box<dyn BrowserPage> {
        let image = image::load_from_memory(&bytes).unwrap();
        let size = [image.width() as usize, image.height() as usize];
        let pixels = image.to_rgba8().into_raw();
        let color_image = egui::ColorImage::from_rgba_unmultiplied(size, &pixels);
        ImagePage::new(name, color_image)
    }

    fn handle_audio_response(&self, name: ContentName, bytes: Vec<u8>) -> Box<dyn BrowserPage> {
        ErrorPage::new("Audio is not yet supported".to_string())
    }
}

impl App for Browser {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Draw search bar
        egui::TopBottomPanel::top("Search bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                // Go to previous page
                if ui.button("Prev").clicked() {
                    if let Some(query) = self.undo_stack.prev() {
                        self.events.push_back(BrowserEvent::Visit(query));
                    }
                }

                // Go to next page
                if ui.button("Next").clicked() {
                    if let Some(query) = self.undo_stack.next() {
                        self.events.push_back(BrowserEvent::Visit(query));
                    }
                }

                // Search bar
                let text_edit_id = egui::Id::new("search_bar");
                ui.add(egui::TextEdit::singleline(&mut self.query).id(text_edit_id));
                ui.memory_mut(|mem| mem.request_focus(text_edit_id));

                // Search button
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    self.events
                        .push_back(BrowserEvent::Visit(self.query.clone()));
                    self.events
                        .push_back(BrowserEvent::UndoStack(self.query.clone()));
                }
            });
        });

        // Use dynamic dispatch to show page
        self.page.ui(&mut self.events, ctx);

        // Try to read messages (add state to queue to maintain the same order)
        if let Ok((server, response)) = self.message_receiver.try_recv() {
            let page = self.handle_response(server, response);
            self.events.push_back(BrowserEvent::SetPage(page));
        }

        // Handle events
        while let Some(event) = self.events.pop_front() {
            match event {
                BrowserEvent::Visit(query) => {
                    self.query = query;
                    self.page = self.visit();
                }
                BrowserEvent::UndoStack(query) => {
                    self.undo_stack.push(query);
                }
                BrowserEvent::SetPage(page) => {
                    self.page = page;
                }
            }
        }
    }
}

trait BrowserPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context);
}

#[derive(Clone)]
struct IdlePage {}

impl IdlePage {
    fn new() -> Box<dyn BrowserPage> {
        Box::new(IdlePage {})
    }
}

impl BrowserPage for IdlePage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Welcome");
        });
    }
}

#[derive(Clone)]
struct LoadingPage {}

impl LoadingPage {
    fn new() -> Box<dyn BrowserPage> {
        Box::new(LoadingPage {})
    }
}

impl BrowserPage for LoadingPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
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
    fn new(message: String) -> Box<dyn BrowserPage> {
        Box::new(ErrorPage { message })
    }
}

impl BrowserPage for ErrorPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Error");
            ui.label(&self.message);
        });
    }
}

#[derive(Clone)]
struct ListPage {
    server: NodeId,
    names: Vec<ContentName>,
}

impl ListPage {
    fn new(server: NodeId, names: Vec<ContentName>) -> Box<dyn BrowserPage> {
        Box::new(ListPage { server, names })
    }
}

impl BrowserPage for ListPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            for name in self.names.iter() {
                if ui.link(name).clicked() {
                    let query = query(self.server, name);
                    events.push_back(BrowserEvent::Visit(query.clone()));
                    events.push_back(BrowserEvent::UndoStack(query));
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

impl TextPage {
    fn new(server: NodeId, name: ContentName, tokens: Vec<Token>) -> Box<dyn BrowserPage> {
        Box::new(TextPage {
            server,
            name,
            tokens,
        })
    }
}

#[derive(Clone)]
enum Token {
    Text(String),
    Link(String),
}

impl BrowserPage for TextPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.set_width(ui.available_width());
                    ui.spacing_mut().item_spacing.x = 0.0;
                    self.tokens.iter().for_each(|token| {
                        match token {
                            Token::Text(text) => {
                                ui.label(text);
                            }
                            Token::Link(link) => {
                                if ui.link(link).clicked() {
                                    events.push_back(BrowserEvent::Visit(link.clone()));
                                    events.push_back(BrowserEvent::UndoStack(link.clone()));
                                }
                            }
                        };
                    });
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
    fn new(name: ContentName, image: egui::ColorImage) -> Box<dyn BrowserPage> {
        Box::new(ImagePage {
            name,
            image,
            texture: None,
        })
    }
}

impl BrowserPage for ImagePage {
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

impl AudioPage {
    fn new(server: NodeId) -> Box<dyn BrowserPage> {
        Box::new(AudioPage { server })
    }
}

impl BrowserPage for AudioPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Audio page not yet implemented");
        });
    }
}

fn query(server: NodeId, content: &ContentName) -> Query {
    format!("{}/{}", server, content)
}
