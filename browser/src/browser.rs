use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use postcard::{from_bytes, to_allocvec};
use regex::Regex;
use rust_roveri_api::ClientGui;
use rust_roveri_api::ContentName;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::Request;
use rust_roveri_api::Response;
use rust_roveri_api::{ClientGuiMessage, GuiClientMessage};
use std::collections::VecDeque;
use wg_2024::network::NodeId;

use crate::undo_stack::UndoStack;

/// An event that represents an action that is performed by the browser ui
enum BrowserEvent {
    Visit(Query),
    SetPage(Box<dyn BrowserPage>),
    UndoStack(Query),
    CancelRequest,
}

type BrowserEvents = VecDeque<BrowserEvent>;
type Query = String;

fn query(server: NodeId, content: &ContentName) -> Query {
    format!("{}/{}", server, content)
}

pub struct Browser {
    message_sender: Sender<GuiClientMessage>,
    message_receiver: Receiver<ClientGuiMessage>,
    query: Query,
    page: Box<dyn BrowserPage>,
    events: BrowserEvents,
    undo_stack: UndoStack,
}

impl Browser {
    /// Creates a new `Browser` instance.
    ///
    /// # Arguments
    ///
    /// * `message_sender` - A `Sender` for sending messages to the client.
    /// * `message_receiver` - A `Receiver` for receiving messages from the client.
    ///
    /// # Returns
    ///
    /// A new `Browser` instance.
    pub fn new(
        message_sender: Sender<GuiClientMessage>,
        message_receiver: Receiver<ClientGuiMessage>,
    ) -> Self {
        Self {
            message_sender,
            message_receiver,
            query: String::new(),
            page: WelcomePage::new(),
            events: VecDeque::new(),
            undo_stack: UndoStack::new(),
        }
    }

    /// Sends a `ContentRequest` for the address specified by `self.query`.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn visit(&mut self) -> Box<dyn BrowserPage> {
        if self.query.is_empty() {
            WelcomePage::new()
        } else if let Ok(id) = self.query.parse::<NodeId>() {
            self.send_request(id, ContentRequest::List)
        } else if let Some((id, content)) = self.query.split_once('/') {
            if let Ok(id) = id.parse::<NodeId>() {
                self.send_request(id, ContentRequest::Content(content.to_string()))
            } else {
                ErrorPage::new(format!(
                    "Malformed address, '{}' is not a valid <NodeId>",
                    id,
                ))
            }
        } else {
            ErrorPage::new(
                "Malformed address, the address should either be a <NodeId> or a <NodeId>/<ContentName>"
                .to_string(),
            )
        }
    }

    /// Creates a new page based on the result of the conversion of the request to bytes.
    ///
    /// # Arguments
    ///
    /// * `server` - The `NodeId` of the server.
    /// * `request` - The `ContentRequest` to be sent.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn send_request(&mut self, server: NodeId, request: ContentRequest) -> Box<dyn BrowserPage> {
        let Ok(bytes) = to_allocvec(&Request::Content(request)) else {
            return ErrorPage::new("Could not serialize the specified content request".to_string());
        };

        let message = GuiClientMessage::Message {
            dst: server,
            data: bytes,
        };

        if self.message_sender.send(message).is_err() {
            return ErrorPage::new("Could not send message to client".to_string());
        }

        LoadingPage::new()
    }

    /// Handles a response received by the client, returns a new page generated
    /// based on the response received.
    ///
    /// # Arguments
    ///
    /// * `server` - The `NodeId` of the server.
    /// * `response` - The response data as a `Vec<u8>`.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn handle_response(&mut self, server: NodeId, response: Vec<u8>) -> Box<dyn BrowserPage> {
        let Ok(Response::Content(response)) = from_bytes::<Response>(&response) else {
            return ErrorPage::new(format!(
                "Malformed response received by <NodeId> '{}'",
                server
            ));
        };

        match response {
            ContentResponse::List(names) => ListPage::new(server, names),
            ContentResponse::Content(name, content_type, bytes) => match content_type {
                ContentType::Text => self.handle_text_response(server, bytes),
                ContentType::Image => self.handle_image_response(name, bytes),
                ContentType::Audio => self.handle_audio_response(name, bytes),
            },
            ContentResponse::ContentNotFound(name) => {
                ErrorPage::new(format!("Content '{}' not found", name))
            }
            ContentResponse::InternalServerError(message) => {
                ErrorPage::new(format!("Internal server error: '{}'", message))
            }
        }
    }

    /// Handles a text response, returns a `TextPage` if the content is
    /// parsable, otherwise it returns an `ErrorPage`.
    ///
    /// # Arguments
    ///
    /// * `server` - The `NodeId` of the server.
    /// * `bytes` - The response data as a `Vec<u8>`.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn handle_text_response(&self, server: NodeId, bytes: Vec<u8>) -> Box<dyn BrowserPage> {
        if let Ok(text) = String::from_utf8(bytes.to_vec()) {
            let re = Regex::new(r"\[(\d+/\S+)\]|\[(\S+)\]|# (.*)\n").unwrap();
            let mut tokens = Vec::new();
            let mut start = 0;
            for caps in re.captures_iter(&text) {
                if let Some(link) = caps.get(1) {
                    tokens.push(Token::Text(text[start..link.start() - 1].to_string()));
                    tokens.push(Token::Link(link.as_str().to_string()));
                    start = link.end() + 1;
                }

                if let Some(content) = caps.get(2) {
                    tokens.push(Token::Text(text[start..content.start() - 1].to_string()));
                    tokens.push(Token::SelfLink(content.as_str().to_string()));
                    start = content.end() + 1;
                }

                if let Some(title) = caps.get(3) {
                    tokens.push(Token::Text(text[start..title.start() - 2].to_string()));
                    tokens.push(Token::Title(title.as_str().to_string()));
                    start = title.end();
                }
            }
            tokens.push(Token::Text(text[start..].to_string()));
            TextPage::new(server, tokens)
        } else {
            ErrorPage::new("Malformed text content".to_string())
        }
    }

    /// Handles an image response, returns an `ImagePage` if the content is
    /// parsable, otherwise it returns an `ErrorPage`.
    ///
    /// # Arguments
    ///
    /// * `_name` - The name of the content.
    /// * `bytes` - The response data as a `Vec<u8>`.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn handle_image_response(&self, _name: ContentName, bytes: Vec<u8>) -> Box<dyn BrowserPage> {
        if let Ok(image) = image::load_from_memory(&bytes) {
            let size = [image.width() as usize, image.height() as usize];
            let pixels = image.to_rgba8().into_raw();
            let color_image = egui::ColorImage::from_rgba_unmultiplied(size, &pixels);
            ImagePage::new(color_image)
        } else {
            ErrorPage::new("Malformed image content".to_string())
        }
    }

    /// Handles an audio response, unimplemented, returns an `ErrorPage`.
    ///
    /// # Arguments
    ///
    /// * `_name` - The name of the content.
    /// * `_bytes` - The response data as a `Vec<u8>`.
    ///
    /// # Returns
    ///
    /// A `Box<dyn BrowserPage>` representing the new page to be displayed.
    fn handle_audio_response(&self, _name: ContentName, _bytes: Vec<u8>) -> Box<dyn BrowserPage> {
        ErrorPage::new("Audio is not yet supported".to_string())
    }
}

impl ClientGui for Browser {
    fn ui(&mut self, ctx: &egui::Context, ui: &mut egui::Ui) {
        // Draw top bar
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

            // Cancel request
            if ui.button("Cancel").clicked() {
                self.events.push_back(BrowserEvent::CancelRequest);
                self.events.push_back(BrowserEvent::Visit(String::new()));
            }

            // Search bar
            ui.text_edit_singleline(&mut self.query);

            // Search button
            if ui.button("Search").clicked() {
                self.events
                    .push_back(BrowserEvent::Visit(self.query.clone()));
                self.events
                    .push_back(BrowserEvent::UndoStack(self.query.clone()));
            }
        });

        // Use dynamic dispatch to show page
        self.page.ui(&mut self.events, ctx, ui);

        // Try to read messages (add state to queue to maintain the same order)
        if let Ok(message) = self.message_receiver.try_recv() {
            let page = match message {
                ClientGuiMessage::Message { src, data } => self.handle_response(src, data),
                ClientGuiMessage::DestinationNotFound => ErrorPage::new(
                    "Destination not found, the request was taking too much time".to_string(),
                ),
                ClientGuiMessage::DestinationIsClient => {
                    ErrorPage::new("Destination is client".to_string())
                }
            };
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
                BrowserEvent::CancelRequest => {
                    if self
                        .message_sender
                        .send(GuiClientMessage::CancelRequest)
                        .is_err()
                    {
                        let page = ErrorPage::new("Could not send message to client".to_string());
                        self.events.push_back(BrowserEvent::SetPage(page))
                    }
                }
                BrowserEvent::SetPage(page) => {
                    self.page = page;
                }
            }
        }
    }
}

/// A trait for browser pages that implement different types of media
trait BrowserPage {
    fn ui(&mut self, events: &mut BrowserEvents, ctx: &egui::Context, ui: &mut egui::Ui);
}

/// The browser welcome page
#[derive(Clone)]
struct WelcomePage {}

impl WelcomePage {
    fn new() -> Box<dyn BrowserPage> {
        Box::new(WelcomePage {})
    }
}

impl BrowserPage for WelcomePage {
    fn ui(&mut self, _events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading("Welcome");
        ui.label("Start browsing by typing a URL in the following format <NodeId>/<ContentName>");
    }
}

/// The page displayed after a request is sent, displays a spinner
#[derive(Clone)]
struct LoadingPage {}

impl LoadingPage {
    fn new() -> Box<dyn BrowserPage> {
        Box::new(LoadingPage {})
    }
}

impl BrowserPage for LoadingPage {
    fn ui(&mut self, _events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.spinner();
    }
}

/// The page displayed when an error occurs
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
    fn ui(&mut self, _events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading("Error");
        ui.label(&self.message);
    }
}

/// The page displayed when a `List` response is received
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
    fn ui(&mut self, events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading(format!("Index of server {}", self.server));
        for name in self.names.iter() {
            if ui.link(name).clicked() {
                let query = query(self.server, name);
                events.push_back(BrowserEvent::Visit(query.clone()));
                events.push_back(BrowserEvent::UndoStack(query));
            }
        }
    }
}

/// The page displayed when a `Content` response with the type of `ContentText`
/// is received
#[derive(Clone)]
struct TextPage {
    server: NodeId,
    tokens: Vec<Token>,
}

impl TextPage {
    fn new(server: NodeId, tokens: Vec<Token>) -> Box<dyn BrowserPage> {
        Box::new(TextPage { server, tokens })
    }
}

/// Represents an element of a sequence of tokens that are to be displayed by
/// the `TextPage` in different formats
#[derive(Clone)]
enum Token {
    Text(String),
    Link(String),
    SelfLink(String),
    Title(String),
}

impl BrowserPage for TextPage {
    fn ui(&mut self, events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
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
                        Token::SelfLink(content) => {
                            if ui.link(content).clicked() {
                                let link = self.server.to_string() + "/" + content;
                                events.push_back(BrowserEvent::Visit(link.clone()));
                                events.push_back(BrowserEvent::UndoStack(link));
                            }
                        }
                        Token::Title(title) => {
                            ui.heading(title);
                        }
                    };
                });
            });
        });
    }
}

/// The page displayed when a `Content` response with the type of `ContentMedia`
/// is received
#[derive(Clone)]
struct ImagePage {
    image: egui::ColorImage,
    texture: Option<egui::TextureHandle>,
}

impl ImagePage {
    fn new(image: egui::ColorImage) -> Box<dyn BrowserPage> {
        Box::new(ImagePage {
            image,
            texture: None,
        })
    }
}

impl BrowserPage for ImagePage {
    fn ui(&mut self, _events: &mut BrowserEvents, ctx: &egui::Context, ui: &mut egui::Ui) {
        if self.texture.is_none() {
            self.texture = Some(ctx.load_texture(
                "Image",
                self.image.clone(),
                egui::TextureOptions::default(),
            ));
        }

        if let Some(texture) = &self.texture {
            ui.image(texture);
        }
    }
}

/// Unimplemented, this page is never displayed
#[allow(dead_code)]
#[derive(Clone)]
struct AudioPage {
    server: NodeId,
}

#[allow(dead_code)]
impl AudioPage {
    fn new(server: NodeId) -> Box<dyn BrowserPage> {
        Box::new(AudioPage { server })
    }
}

impl BrowserPage for AudioPage {
    fn ui(&mut self, _events: &mut BrowserEvents, _ctx: &egui::Context, ui: &mut egui::Ui) {
        ui.heading("Audio page not yet implemented");
    }
}
